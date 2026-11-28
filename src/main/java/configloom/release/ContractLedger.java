package configloom.release;

import configloom.Boundary;
import configloom.Json;
import configloom.Metrics;
import configloom.Problem;
import configloom.catalog.ContextCatalog;
import configloom.catalog.TenantKey;
import configloom.contract.Contract;
import configloom.contract.ContractRule;
import configloom.store.ContractJournal;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Durable per-tenant sequence of contract versions. The latest version is the active
 * contract adjudicating commits. Registration is idempotent by content: resubmitting the
 * active rules replays the current version instead of appending a new one.
 */
public final class ContractLedger {
    public record Registration(Contract contract, boolean replayed) {
        public Map<String, Object> json() {
            return Json.object("contract", contract.json(), "replayed", replayed);
        }
    }

    private static final long MAX_VERSIONS = 4096;

    private final ContextCatalog catalog;
    private final ContractJournal journal;
    private final Metrics metrics;
    private final Map<TenantKey, TreeMap<Long, Contract>> contracts = new TreeMap<>();

    public ContractLedger(Path path, ContextCatalog catalog, Boundary boundary, Metrics metrics) throws IOException {
        this.catalog = catalog;
        this.metrics = metrics;
        journal = new ContractJournal(path, boundary, record -> restore(parse(record)));
    }

    private ContractLedger(ContextCatalog catalog) {
        this.catalog = catalog;
        this.metrics = null;
        journal = null;
    }

    /** Read-only replay used by offline storage verification; tolerates a missing journal. */
    public static ContractLedger inspect(Path path, ContextCatalog catalog) throws IOException {
        var ledger = new ContractLedger(catalog);
        if (Files.exists(path)) ContractJournal.inspect(path, record -> ledger.restore(parse(record)));
        return ledger;
    }

    private static Contract parse(Map<String, Object> record) {
        Json.fields(record, "version", "tenant", "contract", "atMs");
        if (Json.integer(record.get("version")) != 1) {
            throw new IllegalArgumentException("unsupported contract record version");
        }
        var tenant = new TenantKey(Json.string(record.get("tenant")));
        var contract = Contract.parse(record.get("contract"));
        if (!contract.tenant().equals(tenant)) throw new IllegalArgumentException("contract tenant mismatch");
        if (Json.integer(record.get("atMs")) < 0) throw new IllegalArgumentException("invalid contract timestamp");
        return contract;
    }

    private void restore(Contract contract) throws IOException {
        var versions = contracts.computeIfAbsent(contract.tenant(), tenant -> new TreeMap<>());
        long expected = versions.isEmpty() ? 1 : versions.lastKey() + 1;
        if (contract.version() != expected) {
            throw new IOException("noncontiguous contract history for " + contract.tenant().value());
        }
        versions.put(contract.version(), contract);
    }

    public Contract active(TenantKey tenant) {
        var versions = contracts.get(tenant);
        return versions == null ? null : versions.lastEntry().getValue();
    }

    public Contract find(TenantKey tenant, Long version) {
        if (version == null) {
            Contract active = active(tenant);
            if (active == null) throw Problem.missing("CONTRACT_MISSING", "tenant has no active contract");
            return active;
        }
        var versions = contracts.get(tenant);
        Contract found = versions == null ? null : versions.get(version);
        if (found == null) throw Problem.missing("UNKNOWN_CONTRACT", "contract version is unknown within tenant");
        return found;
    }

    public int versions(TenantKey tenant) {
        var versions = contracts.get(tenant);
        return versions == null ? 0 : versions.size();
    }

    public Registration register(TenantKey tenant, Object input, long atMs) throws IOException {
        if (journal == null) throw new IllegalStateException("contract ledger is read-only");
        List<ContractRule> rules = ContractRule.parseAll(input);
        for (var rule : rules) catalog.require(tenant, rule.context());
        Contract active = active(tenant);
        if (active != null && active.rulesDigest().equals(Contract.rulesDigest(tenant, rules))) {
            return new Registration(active, true);
        }
        long version = active == null ? 1 : active.version() + 1;
        if (version > MAX_VERSIONS) throw new Problem(507, "CONTRACT_LIMIT", "contract version space exhausted");
        var contract = new Contract(tenant, version, rules);
        byte[] record = Json.bytes(Json.object("version", 1, "tenant", tenant.value(),
                "contract", contract.json(), "atMs", atMs));
        if (record.length > ContractJournal.MAX_RECORD) {
            throw new Problem(413, "CONTRACT_LIMIT", "contract exceeds journal frame limit");
        }
        journal.append(record);
        try {
            restore(contract);
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
        metrics.increment(Metrics.Count.CONTRACT_REGISTRATIONS);
        return new Registration(contract, false);
    }
}

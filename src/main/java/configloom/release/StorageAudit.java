package configloom.release;

import configloom.Boundary;
import configloom.Json;
import configloom.Metrics;
import configloom.Settings;
import configloom.catalog.ContextKey;
import configloom.catalog.TenantKey;
import configloom.observe.Offer;
import configloom.observe.SubscriptionState;
import configloom.resolve.DocumentResolver;
import configloom.resolve.EffectiveDocument;
import configloom.store.ObservationStore;
import configloom.store.RevisionJournal;
import configloom.store.StorageReadLease;
import configloom.template.TemplateProblem;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class StorageAudit {
    public record TenantReport(String tenant, long head, long publications, long revocations,
                               int contexts, int subscriptions, int confirmed, int pending,
                               int contracts, long activeContract) {
        Map<String, Object> json() {
            return Json.object("tenant", tenant, "head", head, "publications", publications, "revocations", revocations,
                    "contexts", contexts, "subscriptions", subscriptions, "confirmed", confirmed, "pending", pending,
                    "contracts", contracts, "activeContract", activeContract);
        }
    }

    public record Report(RevisionJournal.Scan journal, List<TenantReport> tenants, long ignoredTemps) {
        public Map<String, Object> json() {
            return Json.object("version", 1, "completeRecords", journal.frames(),
                    "completeBytes", journal.completeBytes(), "fileBytes", journal.fileBytes(),
                    "incompleteBytes", journal.incompleteBytes(), "ignoredCursorTempFiles", ignoredTemps,
                    "tenants", tenants.stream().map(TenantReport::json).toList());
        }
    }

    private record DocumentKey(ContextKey context, long revision) {}

    private static final class Counts {
        private long revocations;
        private long publications;
        private int subscriptions;
        private int confirmed;
        private int pending;
    }

    private final Settings settings;
    private final Map<TenantKey, TenantHistory> histories = new TreeMap<>();
    private final Map<TenantKey, Counts> totals = new TreeMap<>();
    private final DocumentResolver resolver;
    private final Map<DocumentKey, String> digests = new HashMap<>();

    private StorageAudit(Settings settings) {
        this.settings = settings;
        resolver = new DocumentResolver(new Metrics(), Boundary.NONE, settings.documentLimit());
        for (TenantKey tenant : settings.catalog().tenants()) {
            histories.put(tenant, new TenantHistory(tenant));
            totals.put(tenant, new Counts());
        }
    }

    public static Report verify(Settings settings) throws IOException {
        try (var lease = StorageReadLease.open(settings.data())) {
            return new StorageAudit(settings).verify();
        }
    }

    private Report verify() throws IOException {
        Path data = settings.data();
        Path cursorDirectory = data.resolve("subscriptions");
        var journal = load();
        var contracts = ContractLedger.inspect(data.resolve("contracts.v1.log"), settings.catalog());
        for (var tenant : histories.values()) {
            Revision head = tenant.head();
            for (ContextKey context : settings.catalog().contexts(head.tenant())) {
                digest(head, context);
            }
        }
        for (var subscription : ObservationStore.inspect(cursorDirectory, 8192)) {
            verifyCursor(subscription);
        }
        var report = totals.entrySet().stream().map(entry -> {
            TenantKey tenant = entry.getKey();
            Counts count = entry.getValue();
            var active = contracts.active(tenant);
            return new TenantReport(tenant.value(), histories.get(tenant).head().number(),
                    count.publications, count.revocations, settings.catalog().contexts(tenant).size(),
                    count.subscriptions, count.confirmed, count.pending,
                    contracts.versions(tenant), active == null ? 0 : active.version());
        }).toList();
        try (var fileTree = Files.walk(cursorDirectory, 2)) {
            long temporary = fileTree.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".tmp")).count();
            return new Report(journal, report, temporary);
        }
    }

    public static EffectiveDocument document(Settings settings, ContextKey context, long revision) throws IOException {
        settings.catalog().require(context);
        try (var lease = StorageReadLease.open(settings.data())) {
            var audit = new StorageAudit(settings);
            audit.load();
            return audit.resolve(audit.history(context.tenant()).require(revision), context);
        }
    }

    private RevisionJournal.Scan load() throws IOException {
        return RevisionJournal.inspect(settings.data().resolve("revisions.v1.log"), revision -> {
            history(revision.tenant()).install(revision);
            Counts counts = totals.get(revision.tenant());
            if (revision.receipt().activation().kind() == Activation.Kind.PUBLISH) counts.publications++;
            else counts.revocations++;
        });
    }

    private TenantHistory history(TenantKey tenant) throws IOException {
        TenantHistory result = histories.get(tenant);
        if (result == null) throw new IOException("unknown tenant in disk state " + tenant.value());
        return result;
    }

    private void verifyCursor(SubscriptionState state) throws IOException {
        ContextKey context = state.context();
        try {
            settings.catalog().require(context);
            var counts = totals.get(context.tenant());
            counts.subscriptions++;
            if (state.cursor() != null) {
                verifyOffer(context, state.cursor().applied());
                counts.confirmed++;
            }
            if (state.pending() != null) {
                verifyOffer(context, state.pending());
                counts.pending++;
            }
        } catch (IOException | configloom.Problem error) {
            throw new IOException("invalid subscription " + state.subscriber().id() + ": " + error.getMessage(), error);
        }
    }

    private void verifyOffer(ContextKey context, Offer offer) throws IOException {
        Revision revision = history(context.tenant()).require(offer.revision());
        if (!offer.digest().equals(digest(revision, context))) {
            throw new IOException("offer digest differs from effective document " + offer.revision());
        }
    }

    private String digest(Revision revision, ContextKey context) throws IOException {
        var key = new DocumentKey(context, revision.number());
        String known = digests.get(key);
        if (known != null) return known;
        String digest = resolve(revision, context).digest();
        digests.put(key, digest);
        return digest;
    }

    private EffectiveDocument resolve(Revision revision, ContextKey context) throws IOException {
        try {
            return resolver.resolve(revision.material(), context, revision.number());
        } catch (TemplateProblem | configloom.Problem error) {
            throw new IOException("unresolvable context " + context + " at revision " + revision.number(), error);
        }
    }
}

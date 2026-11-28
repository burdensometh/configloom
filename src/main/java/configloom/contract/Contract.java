package configloom.contract;

import configloom.Json;
import configloom.catalog.TenantKey;
import configloom.resolve.EffectiveDocument;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * An immutable, versioned set of tenant constraints. The latest registered contract adjudicates
 * publish and revoke candidates against the final evaluated document of every applicable
 * context. Contracts never rewrite stored material, so historical revisions keep resolving
 * to their original documents.
 */
public final class Contract {
    private final TenantKey tenant;
    private final long version;
    private final List<ContractRule> rules;
    private final String digest;
    private final String rulesDigest;

    public Contract(TenantKey tenant, long version, List<ContractRule> rules) {
        this(tenant, version, rules, null);
    }

    private Contract(TenantKey tenant, long version, List<ContractRule> rules, String expected) {
        if (tenant == null || version < 1 || rules == null || rules.isEmpty()) {
            throw new IllegalArgumentException("invalid contract");
        }
        this.tenant = tenant;
        this.version = version;
        this.rules = List.copyOf(rules);
        digest = Json.digest(Json.object("tenant", tenant.value(), "version", version, "rules", json(rules)));
        if (expected != null && !expected.equals(digest)) {
            throw new IllegalArgumentException("contract digest mismatch");
        }
        rulesDigest = rulesDigest(tenant, rules);
    }

    public TenantKey tenant() {
        return tenant;
    }

    public long version() {
        return version;
    }

    public List<ContractRule> rules() {
        return rules;
    }

    public String digest() {
        return digest;
    }

    /** Content identity independent of the assigned version, used for replay detection. */
    public String rulesDigest() {
        return rulesDigest;
    }

    public ContractRef ref() {
        return new ContractRef(version, digest);
    }

    public Map<String, Object> json() {
        return Json.object("tenant", tenant.value(), "version", version, "rules", json(rules), "digest", digest);
    }

    /**
     * Judges one context's final effective document against every applicable rule.
     * Existence uses the post-evaluation presence: a masked or undefined key is absent.
     */
    public List<Violation> violations(EffectiveDocument document) {
        if (!document.context().tenant().equals(tenant)) {
            throw new IllegalArgumentException("contract belongs to another tenant");
        }
        var found = new ArrayList<Violation>();
        for (var rule : rules) {
            if (!rule.context().matches(document.context())) continue;
            var field = document.fields().get(rule.key());
            boolean present = field != null && !field.masked();
            Map<String, Object> source = field == null ? null : field.origin().json();
            if (!present) {
                if (rule.existence() == ContractRule.Existence.REQUIRED) {
                    found.add(new Violation(Violation.MISSING_KEY, rule, source, null));
                }
                continue;
            }
            if (rule.existence() == ContractRule.Existence.ABSENT) {
                found.add(new Violation(Violation.UNEXPECTED_KEY, rule, source, null));
                continue;
            }
            Object value = field.value();
            var actual = ContractRule.jsonType(value);
            if (rule.type() != ContractRule.JsonType.ANY && actual != rule.type()) {
                found.add(new Violation(Violation.TYPE_MISMATCH, rule, source, actual.name()));
                continue;
            }
            if (rule.bounded()) {
                var number = ContractRule.decimal(value);
                if (rule.min() != null && number.compareTo(rule.min()) < 0
                        || rule.max() != null && number.compareTo(rule.max()) > 0) {
                    found.add(new Violation(Violation.OUT_OF_RANGE, rule, source, value));
                }
            }
        }
        return List.copyOf(found);
    }

    public static String rulesDigest(TenantKey tenant, List<ContractRule> rules) {
        return Json.digest(Json.object("tenant", tenant.value(), "rules", json(rules)));
    }

    public static Contract parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "tenant", "version", "rules", "digest");
        var tenant = new TenantKey(Json.string(data.get("tenant")));
        long version = Json.integer(data.get("version"));
        return new Contract(tenant, version, ContractRule.parseAll(data.get("rules")),
                Json.string(data.get("digest")));
    }

    private static List<Map<String, Object>> json(List<ContractRule> rules) {
        return rules.stream().map(ContractRule::json).toList();
    }
}

package configloom.observe;

import configloom.catalog.ContextKey;
import configloom.catalog.Names;
import configloom.catalog.TenantKey;
import configloom.Json;

import java.util.List;
import java.util.Map;

/**
 * A pinned preview of how a revoke would affect already registered subscriptions.
 *
 * <p>The pinned predecessor is {@code parent}; the revoke material is revision {@code target};
 * the revision the revoke would create is {@code revision}. Every registered subscription of the
 * tenant is classified by comparing the prospective document digest with the document it holds:
 * the pending offer if one exists, otherwise the applied cursor. A digest covers the winning
 * source, so replacing a value with an equal value from another layer still counts as a change.
 */
public record RevokeImpact(TenantKey tenant, long parent, long target, long revision, List<Impact> subscriptions) {
    public enum Baseline { APPLIED, PENDING, NONE }

    /**
     * IMMEDIATE: the next poll after the revoke delivers the change.
     * AFTER_CONFIRMATION: the subscriber must first acknowledge its pending document, then poll.
     * UNCHANGED: the revoke produces the document the subscriber already holds.
     */
    public enum Outcome { IMMEDIATE, AFTER_CONFIRMATION, UNCHANGED }

    public record Impact(String id, ContextKey context, Baseline baseline, Long baselineRevision,
                         String baselineDigest, String candidateDigest, Outcome outcome) {
        public Impact {
            Names.id(id, "subscriber");
            if (context == null || outcome == null || baseline == null) {
                throw new IllegalArgumentException("incomplete impact row");
            }
            Names.digest(candidateDigest);
            if (baseline == Baseline.NONE) {
                if (baselineRevision != null || baselineDigest != null || outcome != Outcome.IMMEDIATE) {
                    throw new IllegalArgumentException("an unobserved subscription has no baseline");
                }
            } else {
                if (baselineRevision == null || baselineRevision < 0) {
                    throw new IllegalArgumentException("baseline revision absent");
                }
                Names.digest(baselineDigest);
                boolean changed = !candidateDigest.equals(baselineDigest);
                Outcome expected = switch (baseline) {
                    case PENDING -> changed ? Outcome.AFTER_CONFIRMATION : Outcome.UNCHANGED;
                    case APPLIED -> changed ? Outcome.IMMEDIATE : Outcome.UNCHANGED;
                    case NONE -> Outcome.IMMEDIATE;
                };
                if (outcome != expected) throw new IllegalArgumentException("impact outcome disagrees with digests");
            }
        }

        public SubscriberKey subscriber() {
            return new SubscriberKey(context.tenant(), id);
        }

        public boolean changed() {
            return outcome != Outcome.UNCHANGED;
        }

        public boolean requiresConfirmation() {
            return outcome == Outcome.AFTER_CONFIRMATION;
        }

        public Map<String, Object> json() {
            return Json.object("id", id, "context", context.json(), "baseline", baseline.name(),
                    "baselineRevision", baselineRevision, "baselineDigest", baselineDigest,
                    "candidateDigest", candidateDigest, "outcome", outcome.name(),
                    "changed", changed(), "requiresConfirmation", requiresConfirmation());
        }

        public static Impact parse(Object value) {
            var fields = Json.map(value);
            Json.fields(fields, "id", "context", "baseline", "baselineRevision", "baselineDigest",
                    "candidateDigest", "outcome", "changed", "requiresConfirmation");
            var impact = new Impact(Json.string(fields.get("id")), ContextKey.parse(fields.get("context")),
                    Baseline.valueOf(Json.string(fields.get("baseline"))),
                    fields.get("baselineRevision") == null ? null : Json.integer(fields.get("baselineRevision")),
                    fields.get("baselineDigest") == null ? null : Json.string(fields.get("baselineDigest")),
                    Json.string(fields.get("candidateDigest")),
                    Outcome.valueOf(Json.string(fields.get("outcome"))));
            if (Json.bool(fields.get("changed")) != impact.changed()
                    || Json.bool(fields.get("requiresConfirmation")) != impact.requiresConfirmation()) {
                throw new IllegalArgumentException("impact flags disagree with outcome");
            }
            return impact;
        }
    }

    public record Counts(long immediate, long afterConfirmation, long unchanged) {
        public long changed() {
            return immediate + afterConfirmation;
        }

        public Map<String, Object> json() {
            return Json.object("immediate", immediate, "afterConfirmation", afterConfirmation,
                    "unchanged", unchanged, "changed", changed());
        }
    }

    public RevokeImpact {
        if (tenant == null || parent < 0 || target < 0 || target > parent || revision != parent + 1) {
            throw new IllegalArgumentException("invalid revoke impact pin");
        }
        subscriptions = List.copyOf(subscriptions);
        for (Impact impact : subscriptions) {
            if (!impact.context().tenant().equals(tenant)) {
                throw new IllegalArgumentException("impact row belongs to another tenant");
            }
        }
    }

    public Counts counts() {
        long immediate = 0;
        long afterConfirmation = 0;
        long unchanged = 0;
        for (Impact impact : subscriptions) {
            switch (impact.outcome()) {
                case IMMEDIATE -> immediate++;
                case AFTER_CONFIRMATION -> afterConfirmation++;
                case UNCHANGED -> unchanged++;
            }
        }
        return new Counts(immediate, afterConfirmation, unchanged);
    }

    public boolean requiresConfirmation() {
        return counts().afterConfirmation() > 0;
    }

    public Map<String, Object> json() {
        return Json.object("tenant", tenant.value(), "parent", parent, "target", target, "revision", revision,
                "counts", counts().json(),
                "subscriptions", subscriptions.stream().map(Impact::json).toList());
    }

    /** Parse the preview response, which carries the candidate validation summary alongside. */
    public static RevokeImpact parse(Object value) {
        var data = Json.map(value);
        Json.fields(data, "tenant", "parent", "target", "revision", "candidate", "counts", "subscriptions");
        var impact = new RevokeImpact(new TenantKey(Json.string(data.get("tenant"))),
                Json.integer(data.get("parent")), Json.integer(data.get("target")),
                Json.integer(data.get("revision")),
                Json.array(data.get("subscriptions")).stream().map(Impact::parse).toList());
        var counts = Json.map(data.get("counts"));
        Json.fields(counts, "immediate", "afterConfirmation", "unchanged", "changed");
        Counts expected = impact.counts();
        if (Json.integer(counts.get("immediate")) != expected.immediate()
                || Json.integer(counts.get("afterConfirmation")) != expected.afterConfirmation()
                || Json.integer(counts.get("unchanged")) != expected.unchanged()
                || Json.integer(counts.get("changed")) != expected.changed()) {
            throw new IllegalArgumentException("revoke impact counts disagree with rows");
        }
        return impact;
    }
}

package configloom.release;

import configloom.catalog.DraftPatch;
import configloom.catalog.Names;
import configloom.catalog.Scope;
import configloom.catalog.TenantKey;
import configloom.Json;
import configloom.Problem;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The order-independent identity and the merged edit stream of a draft set.
 *
 * <p>Members are addressed by their content digest, so a set is exactly a set of
 * digests. Reordering the request keeps the same digest; adding, removing, or
 * replacing a member changes it. Merge happens only after all members are known,
 * which lets drafts that individually miss a reference complement each other in
 * the single resulting material.</p>
 */
final class DraftBatch {
    private static final int MAX_MEMBERS = 64;
    private static final int MAX_REPORTED_CONFLICTS = 32;

    private record Target(Scope scope, String key) {}

    private static final Comparator<Target> TARGET_ORDER = (left, right) -> {
        int order = left.scope().compareTo(right.scope());
        return order != 0 ? order : left.key().compareTo(right.key());
    };

    private static final class Choice {
        private final DraftPatch.Edit edit;
        private final TreeSet<String> members = new TreeSet<>();
        private final LinkedHashSet<DraftPatch.Edit> variants = new LinkedHashSet<>();
        private boolean conflicting;

        Choice(DraftPatch.Edit edit, String member) {
            this.edit = edit;
            members.add(member);
            variants.add(edit);
        }

        void add(DraftPatch.Edit next, String member) {
            members.add(member);
            variants.add(next);
            if (!next.equals(edit)) conflicting = true;
        }
    }

    private DraftBatch() {}

    /**
     * Validates member digests, removes duplicates, and returns them in canonical order.
     */
    static List<String> members(List<String> requested) {
        if (requested == null || requested.isEmpty()) {
            throw new IllegalArgumentException("activation requires at least one draft");
        }
        var ids = new TreeSet<String>();
        for (String id : requested) ids.add(Names.digest(id));
        if (ids.size() > MAX_MEMBERS) {
            throw new IllegalArgumentException("too many drafts in one activation");
        }
        return List.copyOf(ids);
    }

    /**
     * A set of one member keeps that draft's own digest; larger sets get a digest of the
     * canonical sorted member list. Both forms are stable across restarts and reorderings.
     */
    static String digest(List<String> members) {
        if (members == null || members.isEmpty()) throw new IllegalArgumentException("empty draft set");
        if (members.size() == 1) return members.getFirst();
        return Json.digest(Json.object("drafts", List.copyOf(members)));
    }

    /**
     * Merges members in digest order. Equal edits for one scope and key are deduplicated;
     * genuinely different edits for the same target are reported together as a conflict.
     */
    static DraftPatch merge(TenantKey tenant, long base, List<DraftPatch> patches, String digest) {
        var ordered = new TreeMap<String, DraftPatch>();
        for (DraftPatch patch : patches) ordered.put(patch.id(), patch);
        var merged = new TreeMap<Target, Choice>(TARGET_ORDER);
        for (DraftPatch patch : ordered.values()) {
            if (!tenant.equals(patch.tenant()) || patch.base() != base) {
                throw new IllegalStateException("draft member does not match the batch predecessor");
            }
            for (DraftPatch.Edit edit : patch.edits()) {
                var target = new Target(edit.scope(), edit.key());
                Choice existing = merged.get(target);
                if (existing == null) merged.put(target, new Choice(edit, patch.id()));
                else existing.add(edit, patch.id());
            }
        }
        var conflicts = new ArrayList<Target>();
        for (var entry : merged.entrySet()) {
            if (entry.getValue().conflicting) conflicts.add(entry.getKey());
        }
        if (!conflicts.isEmpty()) throw conflict(merged, conflicts);
        var edits = new ArrayList<DraftPatch.Edit>(merged.size());
        for (Choice choice : merged.values()) edits.add(choice.edit);
        return new DraftPatch(tenant, base, edits, digest);
    }

    private static Problem conflict(TreeMap<Target, Choice> merged, List<Target> conflicts) {
        var reported = conflicts.stream().limit(MAX_REPORTED_CONFLICTS).map(target -> {
            Choice choice = merged.get(target);
            return Json.object("scope", target.scope().json(), "key", target.key(),
                    "drafts", List.copyOf(choice.members),
                    "edits", choice.variants.stream().map(DraftPatch.Edit::json).toList());
        }).toList();
        Map<String, Object> detail = Json.object("conflicts", reported, "count", conflicts.size());
        return new Problem(409, "DRAFT_CONFLICT",
                "drafts define different edits for the same scope and key", detail);
    }
}

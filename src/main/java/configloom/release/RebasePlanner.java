package configloom.release;

import configloom.Json;
import configloom.catalog.Definition;
import configloom.catalog.DraftNormalizer;
import configloom.catalog.DraftPatch;
import configloom.catalog.LayerSet;
import configloom.catalog.Scope;
import configloom.catalog.TenantKey;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Replays an old draft against a newer revision using a three-way merge over the draft's
 * original base revision, the requested target revision and the draft's own intended change.
 * MASK, DROP and an explicit SET null are distinct states and never collapse into one another.
 */
public final class RebasePlanner {
    /** State of one scope/key slot in a revision material, or the intended end state of an edit. */
    public sealed interface Node {
        Map<String, Object> json();

        /** The key has no definition on this layer. */
        record Absent() implements Node {
            @Override
            public Map<String, Object> json() {
                return Json.object("state", "ABSENT");
            }
        }

        /** A visible definition, whose JSON value is allowed to be an explicit null. */
        record Defined(Definition definition) implements Node {
            @Override
            public Map<String, Object> json() {
                return Json.object("state", "DEFINED", "definition", definition.json());
            }
        }

        /** A masking definition that hides any lower-layer value. */
        record Masked(Definition definition) implements Node {
            @Override
            public Map<String, Object> json() {
                return Json.object("state", "MASKED", "definition", definition.json());
            }
        }
    }

    public record Applied(Scope scope, String key, Map<String, Object> base, Map<String, Object> current) {
        Map<String, Object> json() {
            return Json.object("scope", scope.json(), "key", key, "base", base, "current", current);
        }
    }

    public record Redundant(Scope scope, String key, String reason, Map<String, Object> base,
                            Map<String, Object> current, Map<String, Object> change) {
        Map<String, Object> json() {
            return Json.object("scope", scope.json(), "key", key, "reason", reason,
                    "base", base, "current", current, "change", change);
        }
    }

    public record Conflict(Scope scope, String key, Map<String, Object> base,
                           Map<String, Object> current, Map<String, Object> change) {
        Map<String, Object> json() {
            return Json.object("scope", scope.json(), "key", key,
                    "base", base, "current", current, "change", change);
        }
    }

    public record Outcome(boolean conflict, long base, long target, DraftPatch draft,
                          List<Applied> applied, List<Redundant> redundant, List<Conflict> conflicts) {
        public Map<String, Object> json() {
            var body = new TreeMap<String, Object>();
            body.put("base", base);
            body.put("target", target);
            if (draft != null) body.put("draft", draft.id());
            body.put("conflict", conflict);
            body.put("applied", applied.stream().map(Applied::json).toList());
            body.put("redundant", redundant.stream().map(Redundant::json).toList());
            body.put("conflicts", conflicts.stream().map(Conflict::json).toList());
            return Map.copyOf(body);
        }
    }

    private final DraftNormalizer normalizer;

    public RebasePlanner(DraftNormalizer normalizer) {
        this.normalizer = normalizer;
    }

    public Outcome plan(DraftPatch source, LayerSet baseMaterial, Revision targetRevision) {
        TenantKey tenant = source.tenant();
        if (!baseMaterial.tenant().equals(tenant) || !targetRevision.tenant().equals(tenant)) {
            throw new IllegalArgumentException("rebase material belongs to another tenant");
        }
        LayerSet targetMaterial = targetRevision.material();
        var carried = new ArrayList<DraftPatch.Edit>();
        var applied = new ArrayList<Applied>();
        var redundant = new ArrayList<Redundant>();
        var conflicts = new ArrayList<Conflict>();
        for (DraftPatch.Edit edit : source.edits()) {
            Node baseNode = node(baseMaterial, edit);
            Node currentNode = node(targetMaterial, edit);
            Node changeNode = node(edit);
            if (same(baseNode, changeNode)) {
                // The edit reproduces what the base already held; check this first so that an
                // untouched no-op (for example dropping an absent key) is never reported as applied.
                redundant.add(new Redundant(edit.scope(), edit.key(), "EDIT_DID_NOT_CHANGE_BASE",
                        baseNode.json(), currentNode.json(), changeNode.json()));
            } else if (same(currentNode, baseNode)) {
                carried.add(edit);
                applied.add(new Applied(edit.scope(), edit.key(), baseNode.json(), currentNode.json()));
            } else if (same(currentNode, changeNode)) {
                redundant.add(new Redundant(edit.scope(), edit.key(), "TARGET_ALREADY_MATCHES",
                        baseNode.json(), currentNode.json(), changeNode.json()));
            } else {
                conflicts.add(new Conflict(edit.scope(), edit.key(),
                        baseNode.json(), currentNode.json(), changeNode.json()));
            }
        }
        long target = targetRevision.number();
        if (!conflicts.isEmpty()) {
            return new Outcome(true, source.base(), target, null,
                    List.copyOf(applied), List.copyOf(redundant), List.copyOf(conflicts));
        }
        // Every intended change already exists at the target: there is nothing left to carry.
        // Report a successful no-op rebase without staging an empty draft.
        if (carried.isEmpty()) {
            return new Outcome(false, source.base(), target, null,
                    List.copyOf(applied), List.copyOf(redundant), List.of());
        }
        DraftPatch rebased = normalizer.rebuild(tenant, target, carried);
        return new Outcome(false, source.base(), target, rebased,
                List.copyOf(applied), List.copyOf(redundant), List.of());
    }

    private static Node node(LayerSet material, DraftPatch.Edit edit) {
        return fromDefinition(material.layer(edit.scope()).get(edit.key()));
    }

    private static Node node(DraftPatch.Edit edit) {
        return switch (edit.operation()) {
            case DROP -> new Node.Absent();
            case MASK -> new Node.Masked(edit.definition());
            case SET -> new Node.Defined(edit.definition());
        };
    }

    private static Node fromDefinition(Definition definition) {
        if (definition == null) return new Node.Absent();
        if (definition.kind() == Definition.Kind.MASK) return new Node.Masked(definition);
        return new Node.Defined(definition);
    }

    private static boolean same(Node left, Node right) {
        if (left instanceof Node.Absent && right instanceof Node.Absent) return true;
        if (left instanceof Node.Masked mask && right instanceof Node.Masked other) {
            return mask.definition().digest().equals(other.definition().digest());
        }
        if (left instanceof Node.Defined value && right instanceof Node.Defined other) {
            return value.definition().kind() == other.definition().kind()
                    && value.definition().digest().equals(other.definition().digest());
        }
        return false;
    }
}

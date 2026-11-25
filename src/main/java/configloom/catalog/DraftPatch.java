package configloom.catalog;

import configloom.Json;

import java.util.List;
import java.util.Map;
import java.util.Objects;

public record DraftPatch(TenantKey tenant, long base, List<Edit> edits, String id) {
    public enum Operation { SET, MASK, DROP }

    public record Edit(Scope scope, String key, Operation operation, Definition definition) {
        public Edit {
            Objects.requireNonNull(scope);
            Names.key(key);
            Objects.requireNonNull(operation);
            boolean valid = switch (operation) {
                case SET -> definition != null && definition.kind() != Definition.Kind.MASK;
                case MASK -> definition != null && definition.kind() == Definition.Kind.MASK;
                case DROP -> definition == null;
            };
            if (!valid) throw new IllegalArgumentException("edit does not match operation " + operation);
        }

        public Map<String, Object> json() {
            return Json.object("scope", scope.json(), "key", key, "op", operation.name(),
                    "definition", definition == null ? null : definition.json());
        }
    }

    public DraftPatch {
        Objects.requireNonNull(tenant);
        edits = List.copyOf(edits);
        if (base < 0 || edits.isEmpty()) throw new IllegalArgumentException("invalid draft base or empty draft");
        Names.digest(id);
    }

    public Map<String, Object> json() {
        return Json.object("tenant", tenant.value(), "base", base, "draft", id,
                "edits", edits.stream().map(Edit::json).toList());
    }
}

package configloom.catalog;

import configloom.Json;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

public final class DraftNormalizer {
    public static final String COMPILED_KIND = "COMPILED_TEMPLATE";

    @FunctionalInterface
    public interface Compiler {
        Definition compile(String key, String source);
    }

    private static final int MAX_EDITS = 2048;
    private final ContextCatalog contexts;
    private final Compiler compiler;

    private record Target(Scope scope, String key) {}

    public DraftNormalizer(ContextCatalog contexts, Compiler compiler) {
        this.contexts = contexts;
        this.compiler = compiler;
    }

    public DraftPatch normalize(TenantKey tenant, long base, Object input) {
        contexts.contexts(tenant);
        List<?> raw = Json.array(input);
        if (raw.isEmpty() || raw.size() > MAX_EDITS) throw new IllegalArgumentException("invalid draft edit count");
        var targets = new HashSet<Target>();
        var edits = new ArrayList<DraftPatch.Edit>(raw.size());
        for (Object item : raw) {
            DraftPatch.Edit edit = read(item);
            contexts.require(tenant, edit.scope());
            if (!targets.add(new Target(edit.scope(), edit.key()))) {
                throw new IllegalArgumentException("repeated draft scope and key " + edit.key());
            }
            edits.add(edit);
        }
        edits.sort(Comparator.comparing(DraftPatch.Edit::scope).thenComparing(DraftPatch.Edit::key));
        String id = Json.digest(Json.object("tenant", tenant.value(), "base", base,
                "edits", edits.stream().map(DraftPatch.Edit::json).toList()));
        return new DraftPatch(tenant, base, edits, id);
    }

    private DraftPatch.Edit read(Object input) {
        Map<String, Object> entry = Json.map(input);
        Json.fields(entry, "scope", "key", "op", "kind", "value");
        Scope scope = Scope.parse(entry.get("scope"));
        String key = Names.key(Json.string(entry.get("key")));
        var operation = DraftPatch.Operation.valueOf(Json.string(entry.get("op")));
        if (operation == DraftPatch.Operation.SET) {
            String kind = entry.containsKey("kind") ? Json.string(entry.get("kind")) : "LITERAL";
            if (kind.equals(COMPILED_KIND)) {
                var definition = compiler.compile(key, Json.string(Json.required(entry, "value")));
                return new DraftPatch.Edit(scope, key, operation, definition);
            }
            var definition = new Definition(Definition.Kind.valueOf(kind), Json.required(entry, "value"));
            return new DraftPatch.Edit(scope, key, operation, definition);
        }
        if (entry.containsKey("value") || entry.containsKey("kind")) {
            throw new IllegalArgumentException("MASK and DROP accept no value or definition kind");
        }
        Definition definition = operation == DraftPatch.Operation.MASK
                ? new Definition(Definition.Kind.MASK, null) : null;
        return new DraftPatch.Edit(scope, key, operation, definition);
    }
}

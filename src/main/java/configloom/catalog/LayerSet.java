package configloom.catalog;

import configloom.Json;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

public final class LayerSet {
    public static final int MAX_DEFINITIONS = 32_768;
    private final TenantKey tenant;
    private final Map<Scope, Map<String, Definition>> scopes;
    private final String digest;

    private LayerSet(TenantKey tenant, Map<Scope, Map<String, Definition>> scopes) {
        this.tenant = Objects.requireNonNull(tenant);
        var frozen = new TreeMap<Scope, Map<String, Definition>>();
        int count = 0;
        for (var entry : scopes.entrySet()) {
            if (!entry.getValue().isEmpty()) {
                frozen.put(entry.getKey(), Collections.unmodifiableMap(new TreeMap<>(entry.getValue())));
                count += entry.getValue().size();
            }
        }
        if (count > MAX_DEFINITIONS) throw new IllegalArgumentException("too many tenant definitions");
        this.scopes = Collections.unmodifiableMap(frozen);
        digest = Json.digest(json());
    }

    public static LayerSet empty(TenantKey tenant) {
        return new LayerSet(tenant, Map.of());
    }

    public static LayerSet of(TenantKey tenant, Map<Scope, Map<String, Definition>> layers) {
        return new LayerSet(tenant, layers);
    }

    public TenantKey tenant() {
        return tenant;
    }

    public String digest() {
        return digest;
    }

    public Map<Scope, Map<String, Definition>> layers() {
        return scopes;
    }

    public Map<String, Definition> layer(Scope scope) {
        return scopes.getOrDefault(scope, Map.of());
    }

    public LayerSet edit(DraftPatch draft) {
        if (!tenant.equals(draft.tenant())) throw new IllegalArgumentException("draft belongs to another tenant");
        var merged = new TreeMap<>(scopes);
        var edits = new TreeMap<Scope, Map<String, Definition>>();
        for (var operation : draft.edits()) {
            Map<String, Definition> layer = edits.computeIfAbsent(operation.scope(), scope ->
                    new TreeMap<>(layer(scope)));
            if (operation.operation() == DraftPatch.Operation.DROP) {
                layer.remove(operation.key());
            } else {
                layer.put(operation.key(), operation.definition());
            }
        }
        merged.putAll(edits);
        return new LayerSet(tenant, merged);
    }

    public Map<String, Object> json() {
        var layers = new ArrayList<>();
        for (var entry : scopes.entrySet()) {
            var definitions = new TreeMap<String, Object>();
            entry.getValue().forEach((key, definition) -> definitions.put(key, definition.json()));
            layers.add(Json.object("scope", entry.getKey().json(), "definitions", definitions));
        }
        return Json.object("tenant", tenant.value(), "layers", layers);
    }

    public static LayerSet parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "tenant", "layers");
        TenantKey tenant = new TenantKey(Json.string(data.get("tenant")));
        var layers = new TreeMap<Scope, Map<String, Definition>>();
        for (Object raw : Json.array(data.get("layers"))) {
            var row = Json.map(raw);
            Json.fields(row, "scope", "definitions");
            Scope scope = Scope.parse(row.get("scope"));
            var layer = new TreeMap<String, Definition>();
            Json.map(row.get("definitions")).forEach((key, definition) ->
                    layer.put(Names.key(key), Definition.parse(definition)));
            if (layers.putIfAbsent(scope, layer) != null || layer.isEmpty()) {
                throw new IllegalArgumentException("duplicate or empty material scope");
            }
        }
        return new LayerSet(tenant, layers);
    }
}

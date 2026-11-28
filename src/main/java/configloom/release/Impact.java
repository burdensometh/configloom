package configloom.release;

import configloom.catalog.ContextCatalog;
import configloom.catalog.ContextKey;
import configloom.catalog.Definition;
import configloom.catalog.LayerSet;
import configloom.catalog.Scope;
import configloom.catalog.TenantKey;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Computes the registered contexts whose effective documents can differ between two tenant
 * material revisions. A context is affected only when a winning definition on its overlay
 * stack (tenant, its environment, its application) changed. Every other registered context
 * observes the exact same winners as the previously validated head, so its resolution result
 * and provenance chain are unchanged and it can be skipped during narrow validation.
 */
public final class Impact {
    public record Change(Scope scope, String key, Definition before, Definition after) {}

    private Impact() {}

    public static List<Change> diff(LayerSet previous, LayerSet candidate) {
        if (!previous.tenant().equals(candidate.tenant())) {
            throw new IllegalArgumentException("material belongs to another tenant");
        }
        var scopes = new TreeSet<Scope>();
        scopes.addAll(previous.scopes());
        scopes.addAll(candidate.scopes());
        var changes = new ArrayList<Change>();
        for (Scope scope : scopes) {
            Map<String, Definition> before = previous.layer(scope);
            Map<String, Definition> after = candidate.layer(scope);
            var keys = new TreeSet<String>();
            keys.addAll(before.keySet());
            keys.addAll(after.keySet());
            for (String key : keys) {
                Definition left = before.get(key);
                Definition right = after.get(key);
                if (!Objects.equals(left, right)) changes.add(new Change(scope, key, left, right));
            }
        }
        return List.copyOf(changes);
    }

    public static List<ContextKey> affected(ContextCatalog catalog, LayerSet previous, LayerSet candidate) {
        TenantKey tenant = candidate.tenant();
        var changes = diff(previous, candidate);
        if (changes.isEmpty()) return List.of();
        var affected = new TreeSet<ContextKey>();
        for (ContextKey context : catalog.contexts(tenant)) {
            for (Change change : changes) {
                if (change.scope().matches(context)) {
                    affected.add(context);
                    break;
                }
            }
        }
        return List.copyOf(affected);
    }
}

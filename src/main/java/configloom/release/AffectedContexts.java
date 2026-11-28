package configloom.release;

import configloom.catalog.ContextCatalog;
import configloom.catalog.ContextKey;
import configloom.catalog.Definition;
import configloom.catalog.LayerSet;
import configloom.catalog.Scope;

import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Maps the structural difference between two tenant materials onto the contexts whose effective
 * documents can possibly change. An application-layer edit can only reach its own context, so a
 * narrow publish wakes exactly that context; environment and tenant layer edits fan out to the
 * contexts the layer participates in. Contexts outside the answer keep identical winning
 * definitions and therefore identical effective documents and digests.
 */
final class AffectedContexts {
    private AffectedContexts() {}

    static Set<ContextKey> between(LayerSet previous, LayerSet next, ContextCatalog catalog) {
        if (!previous.tenant().equals(next.tenant())) {
            throw new IllegalArgumentException("materials belong to different tenants");
        }
        var scopes = new HashSet<Scope>();
        scopes.addAll(previous.layerScopes());
        scopes.addAll(next.layerScopes());
        var affected = new HashSet<ContextKey>();
        for (Scope scope : scopes) {
            if (changed(previous.layer(scope), next.layer(scope))) {
                for (ContextKey context : catalog.contexts(next.tenant())) {
                    if (scope.matches(context)) affected.add(context);
                }
            }
        }
        return affected;
    }

    private static boolean changed(Map<String, Definition> before, Map<String, Definition> after) {
        if (before.size() != after.size()) return true;
        for (var entry : before.entrySet()) {
            if (!Objects.equals(entry.getValue(), after.get(entry.getKey()))) return true;
        }
        return false;
    }
}

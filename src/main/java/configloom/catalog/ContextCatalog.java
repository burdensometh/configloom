package configloom.catalog;

import configloom.Problem;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

public final class ContextCatalog {
    public static final int MAX_CONTEXTS = 2048;
    public static final int MAX_TENANTS = 128;

    private final Map<TenantKey, List<ContextKey>> contexts;

    public ContextCatalog(Collection<ContextKey> definitions) {
        if (definitions.isEmpty() || definitions.size() > MAX_CONTEXTS) {
            throw new IllegalArgumentException("registered context count outside 1.." + MAX_CONTEXTS);
        }
        var grouped = new TreeMap<TenantKey, Set<ContextKey>>();
        for (ContextKey key : definitions) {
            if (!grouped.computeIfAbsent(key.tenant(), tenant -> new TreeSet<>()).add(key)) {
                throw new IllegalArgumentException("duplicate context " + key);
            }
        }
        if (grouped.size() > MAX_TENANTS) throw new IllegalArgumentException("too many tenants");
        var immutable = new TreeMap<TenantKey, List<ContextKey>>();
        grouped.forEach((key, contexts) -> immutable.put(key, List.copyOf(contexts)));
        this.contexts = Collections.unmodifiableMap(immutable);
    }

    public Set<TenantKey> tenants() {
        return contexts.keySet();
    }

    public List<ContextKey> contexts(TenantKey tenant) {
        List<ContextKey> result = contexts.get(tenant);
        if (result == null) throw Problem.missing("UNKNOWN_TENANT", "tenant is not registered");
        return result;
    }

    public void require(ContextKey context) {
        if (Collections.binarySearch(contexts(context.tenant()), context) < 0) {
            throw Problem.missing("UNKNOWN_CONTEXT", "context is not registered");
        }
    }

    public void require(TenantKey tenant, Scope scope) {
        if (contexts(tenant).stream().noneMatch(scope::matches)) {
            throw Problem.missing("UNKNOWN_SCOPE", "scope matches no registered context");
        }
    }
}

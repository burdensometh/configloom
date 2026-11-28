package configloom.release;

import configloom.catalog.ContextKey;

import java.util.Set;

/**
 * A durable activation together with the contexts whose effective documents can differ from the
 * parent revision. Replayed commands carry an empty set because their activation was already
 * announced; the tenant-level gate still repairs a notification that was lost before the first
 * reply reached the client.
 */
public record ChangeNotice(Activation activation, Set<ContextKey> affected) {
    public ChangeNotice {
        affected = Set.copyOf(affected);
    }
}

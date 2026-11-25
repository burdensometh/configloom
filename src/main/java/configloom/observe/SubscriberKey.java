package configloom.observe;

import configloom.catalog.Names;
import configloom.catalog.TenantKey;
import java.util.Objects;

public record SubscriberKey(TenantKey tenant, String id) implements Comparable<SubscriberKey> {
    public SubscriberKey {
        Objects.requireNonNull(tenant);
        Names.id(id, "subscriber");
    }

    @Override
    public int compareTo(SubscriberKey other) {
        int result = tenant.compareTo(other.tenant());
        return result != 0 ? result : id.compareTo(other.id());
    }
}

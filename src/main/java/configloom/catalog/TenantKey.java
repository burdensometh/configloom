package configloom.catalog;

public record TenantKey(String value) implements Comparable<TenantKey> {
    public TenantKey {
        Names.id(value, "tenant");
    }

    @Override
    public int compareTo(TenantKey other) {
        return value.compareTo(other.value());
    }
}

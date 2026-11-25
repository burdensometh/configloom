package configloom.catalog;

import configloom.Json;
import java.util.Map;
import java.util.Objects;

public record ContextKey(TenantKey tenant, String environment, String application)
        implements Comparable<ContextKey> {
    public ContextKey {
        Objects.requireNonNull(tenant, "tenant");
        Names.id(environment, "environment");
        Names.id(application, "application");
    }

    public Map<String, Object> json() {
        return Json.object("tenant", tenant.value(), "env", environment, "app", application);
    }

    public static ContextKey parse(Object value) {
        var fields = Json.map(value);
        Json.fields(fields, "tenant", "env", "app");
        return new ContextKey(new TenantKey(Json.string(fields.get("tenant"))), Json.string(fields.get("env")),
                Json.string(fields.get("app")));
    }

    @Override
    public int compareTo(ContextKey other) {
        int order = tenant.compareTo(other.tenant());
        if (order != 0) return order;
        order = environment.compareTo(other.environment());
        if (order != 0) return order;
        return application.compareTo(other.application());
    }
}

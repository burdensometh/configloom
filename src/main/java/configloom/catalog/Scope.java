package configloom.catalog;

import configloom.Json;

import java.util.Map;
import java.util.Objects;

public record Scope(Kind kind, String environment, String application) implements Comparable<Scope> {
    public enum Kind { TENANT, ENVIRONMENT, APPLICATION }

    public Scope {
        Objects.requireNonNull(kind, "kind");
        if (kind == Kind.TENANT) {
            if (environment != null || application != null) throw new IllegalArgumentException("invalid tenant scope");
        } else {
            Names.id(environment, "environment");
            if (kind == Kind.APPLICATION) {
                Names.id(application, "application");
            } else if (application != null) {
                throw new IllegalArgumentException("environment scope includes application");
            }
        }
    }

    public static Scope tenant() {
        return new Scope(Kind.TENANT, null, null);
    }

    public static Scope environment(String environment) {
        return new Scope(Kind.ENVIRONMENT, environment, null);
    }

    public static Scope application(ContextKey context) {
        return new Scope(Kind.APPLICATION, context.environment(), context.application());
    }

    public boolean matches(ContextKey context) {
        return switch (kind) {
            case TENANT -> true;
            case ENVIRONMENT -> environment.equals(context.environment());
            case APPLICATION -> environment.equals(context.environment()) && application.equals(context.application());
        };
    }

    public Map<String, Object> json() {
        return Json.object("kind", kind.name(), "env", environment, "app", application);
    }

    public static Scope parse(Object value) {
        var fields = Json.map(value);
        Json.fields(fields, "kind", "env", "app");
        String env = fields.get("env") == null ? null : Json.string(fields.get("env"));
        String app = fields.get("app") == null ? null : Json.string(fields.get("app"));
        return new Scope(Kind.valueOf(Json.string(fields.get("kind"))), env, app);
    }

    @Override
    public int compareTo(Scope other) {
        int order = kind.compareTo(other.kind());
        if (order != 0 || kind == Kind.TENANT) return order;
        order = environment.compareTo(other.environment());
        if (order != 0 || kind == Kind.ENVIRONMENT) return order;
        return application.compareTo(other.application());
    }
}

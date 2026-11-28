package configloom.contract;

import configloom.Json;
import configloom.catalog.Names;
import configloom.catalog.Scope;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;

/**
 * One constraint binding a context selector and a configuration key to existence, JSON type
 * and numeric range expectations. Judgement always uses the final evaluated value of a
 * context's effective document, so the same key may satisfy different rules per application.
 */
public record ContractRule(Scope context, String key, Existence existence, JsonType type,
                           BigDecimal min, BigDecimal max) implements Comparable<ContractRule> {
    public enum Existence { REQUIRED, OPTIONAL, ABSENT }
    public enum JsonType { ANY, STRING, NUMBER, BOOLEAN, OBJECT, ARRAY, NULL }

    public static final int MAX_RULES = 512;

    public ContractRule {
        Objects.requireNonNull(context, "context");
        Names.key(key);
        Objects.requireNonNull(existence, "existence");
        Objects.requireNonNull(type, "type");
        if ((min != null || max != null) && type != JsonType.NUMBER) {
            throw new IllegalArgumentException("numeric range requires NUMBER type");
        }
        if (min != null && max != null && min.compareTo(max) > 0) {
            throw new IllegalArgumentException("range minimum exceeds maximum");
        }
    }

    public boolean bounded() {
        return min != null || max != null;
    }

    public Map<String, Object> json() {
        return Json.object("context", context.json(), "key", key, "existence", existence.name(),
                "type", type.name(), "min", min, "max", max);
    }

    public static ContractRule parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "context", "key", "existence", "type", "min", "max");
        Scope context = Scope.parse(Json.required(data, "context"));
        String key = Names.key(Json.string(Json.required(data, "key")));
        var existence = data.get("existence") == null ? Existence.REQUIRED
                : Existence.valueOf(Json.string(data.get("existence")));
        var type = data.get("type") == null ? JsonType.ANY : JsonType.valueOf(Json.string(data.get("type")));
        BigDecimal min = data.get("min") == null ? null : decimal(data.get("min"));
        BigDecimal max = data.get("max") == null ? null : decimal(data.get("max"));
        if ((min != null || max != null) && type == JsonType.ANY) type = JsonType.NUMBER;
        return new ContractRule(context, key, existence, type, min, max);
    }

    public static List<ContractRule> parseAll(Object input) {
        List<?> raw = Json.array(input);
        if (raw.isEmpty() || raw.size() > MAX_RULES) throw new IllegalArgumentException("invalid contract rule count");
        var rules = new TreeSet<ContractRule>();
        for (Object item : raw) {
            if (!rules.add(parse(item))) throw new IllegalArgumentException("duplicate contract context and key");
        }
        return List.copyOf(rules);
    }

    public static JsonType jsonType(Object value) {
        return switch (value) {
            case null -> JsonType.NULL;
            case String ignored -> JsonType.STRING;
            case Boolean ignored -> JsonType.BOOLEAN;
            case BigDecimal ignored -> JsonType.NUMBER;
            case Integer ignored -> JsonType.NUMBER;
            case Long ignored -> JsonType.NUMBER;
            case Map<?, ?> ignored -> JsonType.OBJECT;
            case List<?> ignored -> JsonType.ARRAY;
            default -> throw new IllegalArgumentException("unsupported evaluated value");
        };
    }

    public static BigDecimal decimal(Object value) {
        if (value instanceof BigDecimal decimal) return decimal;
        if (value instanceof Integer integer) return BigDecimal.valueOf(integer.longValue());
        if (value instanceof Long longValue) return BigDecimal.valueOf(longValue);
        throw new IllegalArgumentException("expected JSON number");
    }

    @Override
    public int compareTo(ContractRule other) {
        int order = context.compareTo(other.context);
        return order != 0 ? order : key.compareTo(other.key);
    }
}

package configloom.catalog;

import configloom.Json;

import java.util.Map;

public record Definition(Kind kind, Object value, String digest) {
    public enum Kind { LITERAL, TEMPLATE, MASK }

    public Definition {
        if (kind == null) throw new IllegalArgumentException("definition needs a kind");
        if (kind == Kind.TEMPLATE && !(value instanceof String) && !(value instanceof Map<?, ?>)) {
            throw new IllegalArgumentException("template definition expects text or a compiled object");
        }
        if (kind == Kind.MASK && value != null) throw new IllegalArgumentException("mask has no value");
        value = Json.freeze(value);
        if (Json.bytes(value).length > 48 * 1024) {
            throw new IllegalArgumentException("definition value exceeds 48 KiB");
        }
        String expected = Json.digest(body(kind, canonical(kind, value)));
        if (digest != null && !expected.equals(digest)) throw new IllegalArgumentException("definition digest mismatch");
        digest = expected;
    }

    public Definition(Kind kind, Object value) {
        this(kind, value, null);
    }

    private static Object canonical(Kind kind, Object value) {
        return kind == Kind.TEMPLATE && value instanceof Map<?, ?> ? compiledSource(value) : value;
    }

    public static String compiledSource(Object value) {
        var fields = Json.map(value);
        Json.fields(fields, "compiled", "source", "parts");
        if (Json.integer(Json.required(fields, "compiled")) != 1) {
            throw new IllegalArgumentException("unsupported compiled template marker");
        }
        Json.array(Json.required(fields, "parts"));
        return Json.string(Json.required(fields, "source"));
    }

    private static Map<String, Object> body(Kind kind, Object value) {
        return Json.object("kind", kind.name(), "value", value);
    }

    public Map<String, Object> json() {
        return body(kind, canonical(kind, value));
    }

    public Map<String, Object> stored() {
        return body(kind, value);
    }

    public static Definition parse(Object value) {
        var fields = Json.map(value);
        Json.fields(fields, "kind", "value");
        return new Definition(Kind.valueOf(Json.string(fields.get("kind"))), Json.required(fields, "value"));
    }
}

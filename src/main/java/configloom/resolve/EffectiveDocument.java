package configloom.resolve;

import configloom.catalog.ContextKey;
import configloom.catalog.Names;
import configloom.Json;
import configloom.Problem;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

public final class EffectiveDocument {
    public record Field(boolean masked, Object value, Origin origin) {
        public Map<String, Object> json() {
            if (masked) return Json.object("present", false, "origin", origin.json());
            return Json.object("present", true, "value", value, "origin", origin.json());
        }
    }

    private final ContextKey context;
    private final long revision;
    private final Map<String, Field> fields;
    private final Map<String, Object> body;
    private final String digest;

    EffectiveDocument(ContextKey context, long revision, Map<String, Field> fields, int byteLimit) {
        this.context = context;
        this.revision = revision;
        this.fields = Collections.unmodifiableMap(new TreeMap<>(fields));
        var json = new TreeMap<String, Object>();
        this.fields.forEach((key, field) -> json.put(key, field.json()));
        body = Json.object("context", context.json(), "fields", Collections.unmodifiableMap(json));
        byte[] encoded = Json.bytes(body);
        if (encoded.length > byteLimit) throw new Problem(422, "DOCUMENT_LIMIT", "effective document exceeds byte limit");
        digest = Json.digestBytes(encoded);
    }

    public ContextKey context() {
        return context;
    }

    public long revision() {
        return revision;
    }

    public String digest() {
        return digest;
    }

    public Map<String, Field> fields() {
        return fields;
    }

    public Map<String, Object> json() {
        return Json.object("revision", revision, "digest", digest, "document", body);
    }

    public Map<String, Object> explain(String key) {
        Field field = fields.get(Names.key(key));
        if (field == null) throw Problem.missing("UNKNOWN_KEY", "configuration key has no winning definition");
        return Json.object("context", context.json(), "revision", revision, "key", key, "field", field.json());
    }
}

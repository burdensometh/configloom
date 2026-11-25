package configloom.transport;

import com.sun.net.httpserver.HttpExchange;
import configloom.Json;
import configloom.Problem;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;

final class Request {
    private final HttpExchange request;
    private final int maxBytes;
    private final Map<String, String> query;

    Request(HttpExchange request, int maxBytes) {
        this.request = request;
        this.maxBytes = maxBytes;
        this.query = parseQuery(request.getRequestURI().getRawQuery());
    }

    String method() {
        return request.getRequestMethod();
    }

    void requireMethod(String expected) {
        if (!expected.equals(method())) throw new Problem(405, "METHOD", "use " + expected + " for this route");
    }

    String[] route() {
        String path = request.getRequestURI().getRawPath();
        return path.substring(1).split("/", -1);
    }

    String query(String key) {
        return query.get(key);
    }

    String requiredQuery(String key) {
        String value = query(key);
        if (value == null) throw new IllegalArgumentException("missing query parameter " + key);
        return value;
    }

    long queryLong(String key, long fallback) {
        String value = query(key);
        return value == null ? fallback : unsigned(value, key);
    }

    void queryFields(String... supported) {
        var names = java.util.Set.of(supported);
        for (String key : query.keySet()) {
            if (!names.contains(key)) throw new IllegalArgumentException("unknown query parameter " + key);
        }
    }

    String header(String name) {
        var values = request.getRequestHeaders().get(name);
        if (values == null) return null;
        if (values.size() != 1) throw new IllegalArgumentException("duplicate header " + name);
        return values.getFirst();
    }

    long expectedHead() {
        String raw = header("If-Match");
        if (raw == null) throw new Problem(428, "HEAD_REQUIRED", "an If-Match revision is required");
        String tag = raw.strip();
        if (!tag.matches("\"rev-[0-9]+\"")) throw new IllegalArgumentException("expected revision tag in If-Match");
        return unsigned(tag.substring(5, tag.length() - 1), "expected head");
    }

    Map<String, Object> jsonBody() throws IOException {
        String type = header("Content-Type");
        if (type == null || !type.split(";", 2)[0].strip().equalsIgnoreCase("application/json")) {
            throw new Problem(415, "CONTENT_TYPE", "use application/json");
        }
        String length = header("Content-Length");
        if (length != null && unsigned(length, "Content-Length") > maxBytes) {
            throw new Problem(413, "BODY_LIMIT", "request exceeds byte limit");
        }
        byte[] body = request.getRequestBody().readNBytes(maxBytes + 1);
        if (body.length > maxBytes) throw new Problem(413, "BODY_LIMIT", "request exceeds byte limit");
        return Json.map(Json.parse(body));
    }

    static long unsigned(String value, String label) {
        if (!value.matches("[0-9]+")) throw new IllegalArgumentException("invalid " + label);
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException error) {
            throw new IllegalArgumentException("out of range " + label);
        }
    }

    private static Map<String, String> parseQuery(String raw) {
        var result = new TreeMap<String, String>();
        if (raw == null || raw.isEmpty()) return result;
        for (String part : raw.split("&", -1)) {
            int at = part.indexOf('=');
            if (at <= 0) throw new IllegalArgumentException("expected named query parameter");
            String key = URLDecoder.decode(part.substring(0, at), StandardCharsets.UTF_8);
            String value = URLDecoder.decode(part.substring(at + 1), StandardCharsets.UTF_8);
            if (result.putIfAbsent(key, value) != null) throw new IllegalArgumentException("repeated query parameter " + key);
        }
        return result;
    }
}

package configloom.transport;

import com.sun.net.httpserver.HttpExchange;
import configloom.Json;

import java.io.IOException;
import java.util.Map;

record Response(int status, Object body, Map<String, String> headers) {
    static Response json(int status, Object body) {
        return new Response(status, body, Map.of());
    }

    static Response empty(int status) {
        return new Response(status, null, Map.of());
    }

    Response with(String header, String value) {
        var all = new java.util.HashMap<>(headers);
        all.put(header, value);
        return new Response(status, body, Map.copyOf(all));
    }

    void send(HttpExchange exchange) throws IOException {
        var response = exchange.getResponseHeaders();
        response.set("X-ConfigLoom-Protocol", "1");
        response.set("Cache-Control", "no-cache");
        headers.forEach(response::set);
        if (body == null) {
            exchange.sendResponseHeaders(status, -1);
            return;
        }
        byte[] bytes = Json.bytes(body);
        response.set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }

    static String digestTag(String digest) {
        return '"' + digest + '"';
    }

    static String revisionTag(long revision) {
        return "\"rev-" + revision + "\"";
    }
}

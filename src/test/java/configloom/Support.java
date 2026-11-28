package configloom;

import configloom.catalog.ContextCatalog;
import configloom.catalog.ContextKey;
import configloom.catalog.Scope;
import configloom.catalog.TenantKey;
import configloom.store.StoreLayout;
import configloom.transport.ConfigClient;
import configloom.transport.ConfigHttpServer;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

final class Support {
    static final TenantKey EAST = new TenantKey("east");
    static final TenantKey WEST = new TenantKey("west");
    static final ContextKey API = new ContextKey(EAST, "prod", "api");
    static final ContextKey WORKER = new ContextKey(EAST, "prod", "worker");
    static final ContextKey WEST_API = new ContextKey(WEST, "prod", "api");
    static final Clock TIME = Clock.fixed(Instant.ofEpochMilli(1_730_000_000_000L), ZoneOffset.UTC);
    static final List<ContextKey> CONTEXTS = List.of(API, WORKER, WEST_API);

    @FunctionalInterface
    interface Action {
        void run() throws Exception;
    }

    static class Scratch implements AutoCloseable {
        final Path root = Files.createTempDirectory("configloom-test-");

        Scratch() throws IOException {}

        @Override
        public void close() throws IOException {
            try (var paths = Files.walk(root)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
            }
        }
    }

    private Support() {}

    static Settings settings(Path data) throws IOException {
        return settings(data, CONTEXTS);
    }

    static Settings settings(Path data, List<ContextKey> contexts) throws IOException {
        return settings(data, contexts, StoreLayout.V2);
    }

    static Settings settings(Path data, List<ContextKey> contexts, StoreLayout format) throws IOException {
        return new Settings(InetAddress.getByName("127.0.0.1"), 0, data, new ContextCatalog(contexts),
                1024 * 1024, 2 * 1024 * 1024, 128, 64, 5000, format);
    }

    static ConfigHttpServer server(Path data, Boundary boundary) throws IOException {
        return ConfigHttpServer.start(settings(data), TIME, boundary);
    }

    static ConfigHttpServer server(Path data, Boundary boundary, StoreLayout format) throws IOException {
        return ConfigHttpServer.start(settings(data, CONTEXTS, format), TIME, boundary);
    }

    static Map<String, Object> edit(Scope scope, String key, Object value) {
        return Json.object("scope", scope.json(), "key", key, "op", "SET", "value", value);
    }

    static Map<String, Object> template(Scope scope, String key, String text) {
        return Json.object("scope", scope.json(), "key", key, "op", "SET", "kind", "TEMPLATE", "value", text);
    }

    static Map<String, Object> operation(Scope scope, String name, String op) {
        return Json.object("scope", scope.json(), "key", name, "op", op);
    }

    static ConfigClient.Published publish(ConfigClient client, TenantKey tenant, long base, String key,
                                          Object... edits) throws Exception {
        String draft = client.draft(tenant, base, List.of(edits));
        return client.publish(tenant, base, key, draft);
    }

    static ConfigClient.Document document(ConfigClient client, ContextKey context, Long number) throws Exception {
        return client.effective(context, number, null).document().orElseThrow();
    }

    static Map<String, Object> field(ConfigClient.Document doc, String key) {
        return Json.map(doc.fields().get(key));
    }

    static Object value(ConfigClient.Document doc, String key) {
        return Json.required(field(doc, key), "value");
    }

    static String winner(ConfigClient.Document doc, String key) {
        var origin = Json.map(field(doc, key).get("origin"));
        var definition = Json.map(origin.get("winner"));
        return Json.string(Json.map(definition.get("scope")).get("kind"));
    }

    static void check(boolean condition, String label) {
        if (!condition) throw new AssertionError(label);
    }

    static void equal(Object expected, Object actual) {
        if (!Objects.equals(expected, actual)) throw new AssertionError("expected " + expected + ", got " + actual);
    }

    static void reject(String code, Action action) throws Exception {
        try {
            action.run();
        } catch (ConfigClient.Rejected problem) {
            equal(code, problem.code());
            return;
        }
        throw new AssertionError("expected " + code);
    }

    static void io(Action action) throws Exception {
        try {
            action.run();
        } catch (IOException expected) {
            return;
        }
        throw new AssertionError("expected IOException");
    }

    static long metric(ConfigClient client, String name) throws Exception {
        return Json.integer(client.metrics().get(name));
    }

    static final class Fault implements Boundary {
        private final AtomicReference<Point> armed = new AtomicReference<>();

        void arm(Point point) {
            check(armed.compareAndSet(null, point), "fault already armed");
        }

        @Override
        public void at(Point point) throws IOException {
            if (armed.compareAndSet(point, null)) throw new IOException("armed boundary " + point);
        }
    }
}

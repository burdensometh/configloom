package configloom;

import configloom.catalog.ContextCatalog;
import configloom.catalog.ContextKey;
import configloom.catalog.TenantKey;
import configloom.store.StoreLayout;

import java.io.IOException;
import java.io.Reader;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Properties;
import java.util.Set;

public record Settings(InetAddress host, int port, Path data, ContextCatalog catalog, int bodyLimit,
                       int documentLimit, int workerLimit, int waiterLimit, long pollLimitMs,
                       StoreLayout storageFormat) {
    private static final Set<String> PROPERTIES = Set.of(
            "listen.host", "listen.port", "data.dir", "request.max.bytes", "document.max.bytes",
            "requests.max.concurrent", "polls.max.concurrent", "poll.max.ms", "storage.format");

    public Settings {
        if (!host.isLoopbackAddress()) throw new IllegalArgumentException("listen.host must be loopback");
        data = data.toAbsolutePath().normalize();
        if (storageFormat == null) throw new IllegalArgumentException("storage.format is required");
        range("listen.port", port, 0, 65535);
        range("request.max.bytes", bodyLimit, 256, 4 * 1024 * 1024);
        range("document.max.bytes", documentLimit, 256, 8 * 1024 * 1024);
        range("requests.max.concurrent", workerLimit, 2, 4096);
        range("polls.max.concurrent", waiterLimit, 1, workerLimit - 1);
        range("poll.max.ms", pollLimitMs, 1, 30_000);
    }

    private static void range(String setting, long value, long min, long max) {
        if (value < min || value > max) throw new IllegalArgumentException(setting + " outside " + min + ".." + max);
    }

    public static Settings load(Path file) throws IOException {
        var properties = new Properties();
        try (Reader source = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            properties.load(source);
        }
        var contexts = new ArrayList<ContextKey>();
        for (String property : properties.stringPropertyNames()) {
            if (property.startsWith("contexts.")) {
                readContexts(contexts, new TenantKey(property.substring("contexts.".length())),
                        properties.getProperty(property));
            } else if (!PROPERTIES.contains(property)) {
                throw new IllegalArgumentException("unknown setting " + property);
            }
        }
        return new Settings(InetAddress.getByName(properties.getProperty("listen.host", "127.0.0.1")),
                integer(properties, "listen.port", 7490), Path.of(properties.getProperty("data.dir", "var/configloom")),
                new ContextCatalog(contexts), integer(properties, "request.max.bytes", 1_048_576),
                integer(properties, "document.max.bytes", 2_097_152), integer(properties, "requests.max.concurrent", 128),
                integer(properties, "polls.max.concurrent", 96), integer(properties, "poll.max.ms", 15_000),
                format(properties));
    }

    private static StoreLayout format(Properties properties) {
        String raw = properties.getProperty("storage.format", "v2").strip().toUpperCase(java.util.Locale.ROOT);
        try {
            return StoreLayout.valueOf(raw);
        } catch (IllegalArgumentException unknown) {
            throw new IllegalArgumentException("storage.format must be v1 or v2");
        }
    }

    private static void readContexts(ArrayList<ContextKey> results, TenantKey tenant, String property) {
        for (String raw : property.split(",", -1)) {
            String[] pair = raw.strip().split("/", -1);
            if (pair.length != 2) throw new IllegalArgumentException("context must use environment/application");
            results.add(new ContextKey(tenant, pair[0], pair[1]));
        }
    }

    private static int integer(Properties properties, String key, int fallback) {
        return Integer.parseInt(properties.getProperty(key, Integer.toString(fallback)).strip());
    }
}

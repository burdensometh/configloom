package configloom.store;

import configloom.Json;
import configloom.Metrics;
import configloom.Problem;
import configloom.catalog.Definition;
import configloom.catalog.Names;
import configloom.catalog.Scope;
import configloom.catalog.TenantKey;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * Content-addressed store of scope layers (layers.v2.log). Each frame holds one scope's
 * definitions together with the SHA-256 of its canonical identity. A layer is appended at
 * most once per data root: unchanged scopes are referenced by digest and never rewritten,
 * so consecutive publications that touch one scope do not grow the untouched layers.
 * Frames are written without a force and made durable by sync() before the revision that
 * references them is committed; layers orphaned by a crash are ignored on the next scan.
 */
public final class LayerLog {
    public record Layer(TenantKey tenant, Scope scope, Map<String, Definition> definitions, String digest) {}

    public record Inspected(RevisionJournal.Scan scan, Map<String, Layer> layers) {}

    public static final int MAX_RECORD = RevisionJournal.MAX_RECORD;
    private static final int HEADER = 8;
    private static final int MAGIC = 0x434C4C32;
    private static final int VERSION = 2;

    private final Path path;
    private final Metrics metrics;
    private final Map<String, Layer> layers = new HashMap<>();
    private long end;
    private boolean dirty;

    public LayerLog(Path path, Metrics metrics) throws IOException {
        this.path = path;
        this.metrics = metrics;
        if (!Files.exists(path)) {
            byte[] header = ByteBuffer.allocate(HEADER).putInt(MAGIC).putInt(VERSION).array();
            FilesV1.replace(path, header, () -> {});
        }
        try (var file = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            RevisionJournal.Scan result = scan(file, layers);
            if (result.incompleteBytes() > 0) {
                file.truncate(result.completeBytes());
                file.force(true);
            }
            end = result.completeBytes();
        }
    }

    public static String digest(TenantKey tenant, Scope scope, Map<String, Definition> definitions) {
        return Json.digest(Json.object("tenant", tenant.value(), "scope", scope.json(),
                "definitions", json(definitions)));
    }

    public String ensure(TenantKey tenant, Scope scope, Map<String, Definition> definitions) throws IOException {
        String digest = digest(tenant, scope, definitions);
        if (layers.containsKey(digest)) return digest;
        byte[] record = Json.bytes(Json.object("version", VERSION, "tenant", tenant.value(), "scope", scope.json(),
                "definitions", json(definitions), "digest", digest));
        if (record.length > MAX_RECORD) {
            throw new Problem(413, "REVISION_LIMIT", "single scope layer exceeds maximum disk format frame");
        }
        byte[] frame = FilesV1.frame(record);
        try (var file = FileChannel.open(path, StandardOpenOption.WRITE)) {
            if (file.size() != end) throw new IOException("layer log length changed unexpectedly");
            file.position(end);
            FilesV1.write(file, ByteBuffer.wrap(frame));
            end += frame.length;
        }
        dirty = true;
        layers.put(digest, new Layer(tenant, scope, definitions, digest));
        metrics.increment(Metrics.Count.LAYER_WRITES);
        return digest;
    }

    public void sync() throws IOException {
        if (!dirty) return;
        try (var file = FileChannel.open(path, StandardOpenOption.WRITE)) {
            file.force(true);
        }
        dirty = false;
    }

    public Layer get(String digest) {
        return layers.get(digest);
    }

    public Map<String, Layer> layers() {
        return Collections.unmodifiableMap(layers);
    }

    public int size() {
        return layers.size();
    }

    public static Inspected inspect(Path path) throws IOException {
        var layers = new HashMap<String, Layer>();
        try (var file = FileChannel.open(path, StandardOpenOption.READ)) {
            return new Inspected(scan(file, layers), Collections.unmodifiableMap(layers));
        }
    }

    private static RevisionJournal.Scan scan(FileChannel file, Map<String, Layer> sink) throws IOException {
        var header = FilesV1.read(file, 0, HEADER);
        if (header.getInt() != MAGIC || header.getInt() != VERSION) {
            throw new IOException("unsupported layer log header");
        }
        long size = file.size();
        long position = HEADER;
        long records = 0;
        while (position < size) {
            if (size - position < Integer.BYTES) break;
            int length = FilesV1.read(file, position, Integer.BYTES).getInt();
            if (length <= 0 || length > MAX_RECORD) {
                throw new IOException("invalid layer record length at " + position);
            }
            if (size - position < (long) length + FilesV1.FRAME_OVERHEAD) break;
            try {
                var contents = FilesV1.read(file, position + Integer.BYTES, length + Integer.BYTES);
                Layer layer = parse(FilesV1.parseCanonical(FilesV1.openFrame(contents, length)));
                sink.put(layer.digest(), layer);
            } catch (IOException | IllegalArgumentException damaged) {
                throw new IOException("layer record at " + position + ": " + damaged.getMessage(), damaged);
            }
            position += length + FilesV1.FRAME_OVERHEAD;
            records++;
        }
        if (file.size() != size) throw new IOException("layer log changed during scan");
        return new RevisionJournal.Scan(records, position, size);
    }

    private static Layer parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "version", "tenant", "scope", "definitions", "digest");
        if (Json.integer(data.get("version")) != VERSION) throw new IllegalArgumentException("unsupported layer version");
        var tenant = new TenantKey(Json.string(data.get("tenant")));
        Scope scope = Scope.parse(data.get("scope"));
        var definitions = new TreeMap<String, Definition>();
        Json.map(data.get("definitions")).forEach((key, definition) ->
                definitions.put(Names.key(key), Definition.parse(definition)));
        if (definitions.isEmpty()) throw new IllegalArgumentException("layer holds no definitions");
        String digest = Names.digest(Json.string(data.get("digest")));
        if (!digest.equals(digest(tenant, scope, definitions))) {
            throw new IllegalArgumentException("layer digest does not match its content");
        }
        return new Layer(tenant, scope, Collections.unmodifiableMap(definitions), digest);
    }

    private static Map<String, Object> json(Map<String, Definition> definitions) {
        var result = new TreeMap<String, Object>();
        definitions.forEach((key, definition) -> result.put(key, definition.json()));
        return result;
    }
}

package configloom.store;

import configloom.Boundary;
import configloom.Json;
import configloom.Metrics;
import configloom.Problem;
import configloom.catalog.Definition;
import configloom.catalog.LayerSet;
import configloom.catalog.Names;
import configloom.catalog.Scope;
import configloom.catalog.TenantKey;
import configloom.release.CommandReceipt;
import configloom.release.Revision;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Map;
import java.util.TreeMap;

/**
 * Revision journal of the v2 layout (revisions.v2.log). A frame names the tenant, the
 * ordered content digests of its scope layers and the unchanged command receipt; the full
 * material is rebuilt from the layer log. Layers are forced before the referencing frame,
 * so a committed revision never points at missing content, and a torn final frame is
 * truncated on open exactly like the v1 journal.
 */
public final class RevisionJournalV2 implements RevisionLog {
    public static final int MAX_RECORD = RevisionJournal.MAX_RECORD;
    private static final int HEADER = 8;
    private static final int MAGIC = 0x434C5232;
    private static final int VERSION = 2;

    private final Path path;
    private final LayerLog layers;
    private final Boundary boundary;
    private final Metrics metrics;
    private long end;

    public RevisionJournalV2(Path path, LayerLog layers, Boundary boundary, Metrics metrics,
                             RevisionJournal.Visitor visitor) throws IOException {
        this.path = path;
        this.layers = layers;
        this.boundary = boundary;
        this.metrics = metrics;
        if (!Files.exists(path)) {
            byte[] header = ByteBuffer.allocate(HEADER).putInt(MAGIC).putInt(VERSION).array();
            FilesV1.replace(path, header, () -> {});
        }
        try (var file = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            RevisionJournal.Scan result = scan(file, layers.layers(), visitor);
            if (result.incompleteBytes() > 0) {
                file.truncate(result.completeBytes());
                file.force(true);
            }
            end = result.completeBytes();
        }
    }

    @Override
    public void append(Revision revision) throws IOException {
        var references = new ArrayList<Map<String, Object>>();
        for (var entry : revision.material().layers().entrySet()) {
            String digest = layers.ensure(revision.tenant(), entry.getKey(), entry.getValue());
            references.add(Json.object("scope", entry.getKey().json(), "layer", digest));
        }
        layers.sync();
        byte[] record = Json.bytes(Json.object("version", VERSION, "tenant", revision.tenant().value(),
                "layers", references, "receipt", revision.receipt().stored()));
        if (record.length > MAX_RECORD) {
            throw new Problem(413, "REVISION_LIMIT", "stored revision exceeds maximum disk format frame");
        }
        byte[] frame = FilesV1.frame(record);
        try (var file = FileChannel.open(path, StandardOpenOption.WRITE)) {
            if (file.size() != end) throw new IOException("revision journal length changed unexpectedly");
            file.position(end);
            FilesV1.write(file, ByteBuffer.wrap(frame));
            boundary.at(Boundary.Point.REVISION_BEFORE_FORCE);
            file.force(true);
            metrics.increment(Metrics.Count.REVISION_FORCES);
            end += frame.length;
            boundary.at(Boundary.Point.REVISION_AFTER_FORCE);
        }
    }

    public static RevisionJournal.Scan inspect(Path path, Map<String, LayerLog.Layer> layers,
                                               RevisionJournal.Visitor visitor) throws IOException {
        try (var file = FileChannel.open(path, StandardOpenOption.READ)) {
            return scan(file, layers, visitor);
        }
    }

    private static RevisionJournal.Scan scan(FileChannel file, Map<String, LayerLog.Layer> layers,
                                             RevisionJournal.Visitor visitor) throws IOException {
        var header = FilesV1.read(file, 0, HEADER);
        if (header.getInt() != MAGIC || header.getInt() != VERSION) {
            throw new IOException("unsupported revision journal header");
        }
        long size = file.size();
        long position = HEADER;
        long records = 0;
        while (position < size) {
            if (size - position < Integer.BYTES) break;
            int length = FilesV1.read(file, position, Integer.BYTES).getInt();
            if (length <= 0 || length > MAX_RECORD) {
                throw new IOException("invalid revision record length at " + position);
            }
            if (size - position < (long) length + FilesV1.FRAME_OVERHEAD) break;
            try {
                var contents = FilesV1.read(file, position + Integer.BYTES, length + Integer.BYTES);
                visitor.observed(parse(FilesV1.parseCanonical(FilesV1.openFrame(contents, length)), layers));
            } catch (IOException | IllegalArgumentException damaged) {
                throw new IOException("revision record at " + position + ": " + damaged.getMessage(), damaged);
            }
            position += length + FilesV1.FRAME_OVERHEAD;
            records++;
        }
        if (file.size() != size) throw new IOException("revision journal changed during scan");
        return new RevisionJournal.Scan(records, position, size);
    }

    private static Revision parse(Object input, Map<String, LayerLog.Layer> layers) {
        var data = Json.map(input);
        Json.fields(data, "version", "tenant", "layers", "receipt");
        if (Json.integer(data.get("version")) != VERSION) {
            throw new IllegalArgumentException("unsupported revision version");
        }
        var tenant = new TenantKey(Json.string(data.get("tenant")));
        var scopes = new TreeMap<Scope, Map<String, Definition>>();
        Scope previous = null;
        for (Object raw : Json.array(data.get("layers"))) {
            var reference = Json.map(raw);
            Json.fields(reference, "scope", "layer");
            Scope scope = Scope.parse(reference.get("scope"));
            if (previous != null && scope.compareTo(previous) <= 0) {
                throw new IllegalArgumentException("revision layers are not in scope order");
            }
            previous = scope;
            String digest = Names.digest(Json.string(reference.get("layer")));
            LayerLog.Layer layer = layers.get(digest);
            if (layer == null) throw new IllegalArgumentException("revision references an unknown layer");
            if (!layer.tenant().equals(tenant) || !layer.scope().equals(scope)) {
                throw new IllegalArgumentException("layer identity differs from its revision reference");
            }
            scopes.put(scope, layer.definitions());
        }
        return new Revision(LayerSet.of(tenant, scopes), CommandReceipt.parse(data.get("receipt")));
    }
}

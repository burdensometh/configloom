package configloom.store;

import configloom.Boundary;
import configloom.Json;
import configloom.Metrics;
import configloom.release.Revision;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class RevisionJournal {
    public interface Visitor {
        void observed(Revision revision) throws IOException;
    }

    public interface FrameVisitor {
        void observed(byte[] body) throws IOException;
    }

    public record Scan(long frames, long completeBytes, long fileBytes) {
        public long incompleteBytes() {
            return fileBytes - completeBytes;
        }
    }

    public static final int MAX_RECORD = 16 * 1024 * 1024;
    private static final int HEADER = 8;
    private static final int MAGIC = 0x434c5231;

    private final Path path;
    private final Boundary boundary;
    private final Metrics metrics;
    private long end;

    public RevisionJournal(Path path, Boundary boundary, Metrics metrics, Visitor visitor) throws IOException {
        this.path = path;
        this.boundary = boundary;
        this.metrics = metrics;
        if (!Files.exists(path)) {
            byte[] header = ByteBuffer.allocate(HEADER).putInt(MAGIC).putInt(FilesV1.VERSION).array();
            FilesV1.replace(path, header, () -> {});
        }
        try (var file = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            Scan result = scan(file, visitor);
            if (result.incompleteBytes() > 0) {
                file.truncate(result.completeBytes());
                file.force(true);
            }
            end = result.completeBytes();
        }
    }

    public static Scan inspect(Path path, Visitor visitor) throws IOException {
        try (var file = FileChannel.open(path, StandardOpenOption.READ)) {
            return scan(file, visitor);
        }
    }

    public static Scan inspectFrames(Path path, FrameVisitor visitor) throws IOException {
        try (var file = FileChannel.open(path, StandardOpenOption.READ)) {
            return scanFrames(file, visitor);
        }
    }

    private static Scan scan(FileChannel file, Visitor visitor) throws IOException {
        return scanFrames(file, body -> visitor.observed(Revision.parse(FilesV1.parseCanonical(body))));
    }

    private static Scan scanFrames(FileChannel file, FrameVisitor visitor) throws IOException {
        var header = FilesV1.read(file, 0, HEADER);
        if (header.getInt() != MAGIC || header.getInt() != FilesV1.VERSION) {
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
                visitor.observed(FilesV1.openFrame(contents, length));
            } catch (IOException | IllegalArgumentException damaged) {
                throw new IOException("revision record at " + position + ": " + damaged.getMessage(), damaged);
            }
            position += length + FilesV1.FRAME_OVERHEAD;
            records++;
        }
        if (file.size() != size) throw new IOException("revision journal changed during scan");
        return new Scan(records, position, size);
    }

    public void append(byte[] record) throws IOException {
        if (record.length == 0 || record.length > MAX_RECORD) {
            throw new IllegalArgumentException("revision exceeds maximum disk format frame");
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
}

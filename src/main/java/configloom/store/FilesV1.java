package configloom.store;

import configloom.Json;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.zip.CRC32C;

final class FilesV1 {
    static final int VERSION = 1;
    static final int FRAME_OVERHEAD = Integer.BYTES * 2;

    @FunctionalInterface
    interface Run {
        void run() throws IOException;
    }

    private FilesV1() {}

    static void directory(Path path) throws IOException {
        if (Files.isDirectory(path)) return;
        Path parent = path.getParent();
        if (parent != null) directory(parent);
        try {
            Files.createDirectory(path);
        } catch (java.nio.file.FileAlreadyExistsException error) {
            if (!Files.isDirectory(path)) throw error;
        }
        if (parent != null) forceDirectory(parent);
    }

    static void forceDirectory(Path path) throws IOException {
        try (var channel = FileChannel.open(path, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    static void replace(Path target, byte[] content, Run beforeMove) throws IOException {
        Path pending = Files.createTempFile(target.getParent(), ".pending-", ".tmp");
        try {
            try (var file = FileChannel.open(pending, StandardOpenOption.WRITE)) {
                write(file, ByteBuffer.wrap(content));
                file.force(true);
            }
            beforeMove.run();
            Files.move(pending, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            forceDirectory(target.getParent());
        } finally {
            Files.deleteIfExists(pending);
        }
    }

    static void write(FileChannel target, ByteBuffer bytes) throws IOException {
        while (bytes.hasRemaining()) target.write(bytes);
    }

    static void write(FileChannel target, ByteBuffer bytes, long position) throws IOException {
        long written = 0;
        while (bytes.hasRemaining()) written += target.write(bytes, position + written);
    }

    static ByteBuffer read(FileChannel source, long offset, int length) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(length);
        while (buffer.hasRemaining()) {
            int n = source.read(buffer, offset + buffer.position());
            if (n < 0) throw new EOFException("file truncated at byte " + offset);
        }
        return buffer.flip();
    }

    static byte[] frame(byte[] value) {
        return ByteBuffer.allocate(FRAME_OVERHEAD + value.length)
                .putInt(value.length).put(value).putInt(crc(value)).array();
    }

    static byte[] openFrame(ByteBuffer data, int length) throws IOException {
        byte[] body = new byte[length];
        data.get(body);
        int expected = data.getInt();
        if (expected != crc(body)) throw new IOException("CRC32C mismatch");
        return body;
    }

    static Object parseCanonical(byte[] body) throws IOException {
        try {
            Object value = Json.parse(body);
            if (!Arrays.equals(Json.bytes(value), body)) {
                throw new IOException("record is not canonical JSON");
            }
            return value;
        } catch (IllegalArgumentException malformed) {
            throw new IOException("invalid canonical JSON record", malformed);
        }
    }

    private static int crc(byte[] value) {
        var crc = new CRC32C();
        crc.update(value, 0, value.length);
        return (int) crc.getValue();
    }
}

package configloom.store;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class DataRoot implements AutoCloseable {
    private static final byte[] MARKER = "ConfigLoom storage v1\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);

    private final Path path;
    private final FileChannel channel;
    private final FileLock lock;

    private DataRoot(Path path, FileChannel channel, FileLock lock) {
        this.path = path;
        this.channel = channel;
        this.lock = lock;
    }

    public static DataRoot open(Path path) throws IOException {
        path = path.toAbsolutePath().normalize();
        FilesV1.directory(path);
        FileChannel channel = FileChannel.open(path.resolve("broker.lock"), StandardOpenOption.CREATE,
                StandardOpenOption.WRITE);
        try {
            FileLock lock;
            try {
                lock = channel.tryLock();
            } catch (OverlappingFileLockException error) {
                throw new IOException("ConfigLoom data directory is already in use", error);
            }
            if (lock == null) throw new IOException("ConfigLoom data directory is already in use");
            var root = new DataRoot(path, channel, lock);
            root.validate();
            return root;
        } catch (IOException | RuntimeException failed) {
            try {
                channel.close();
            } catch (IOException close) {
                failed.addSuppressed(close);
            }
            throw failed;
        }
    }

    public Path journal() {
        return path.resolve("revisions.v1.log");
    }

    public Path contracts() {
        return path.resolve("contracts.v1.log");
    }

    public Path observations() {
        return path.resolve("subscriptions");
    }

    private Path marker() {
        return path.resolve("storage.v1");
    }

    private void validate() throws IOException {
        if (!Files.exists(marker())) return;
        if (Files.size(marker()) != MARKER.length || !java.util.Arrays.equals(Files.readAllBytes(marker()), MARKER)) {
            throw new IOException("unknown ConfigLoom storage marker");
        }
        if (!Files.isRegularFile(journal()) || !Files.isDirectory(observations())) {
            throw new IOException("initialized ConfigLoom storage is missing required files");
        }
    }

    public void initializeMarker() throws IOException {
        if (!Files.exists(marker())) FilesV1.replace(marker(), MARKER, () -> {});
    }

    @Override
    public void close() throws IOException {
        try (channel) {
            lock.release();
        }
    }
}

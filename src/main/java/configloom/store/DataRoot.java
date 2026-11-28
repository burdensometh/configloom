package configloom.store;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class DataRoot implements AutoCloseable {
    private static final byte[] MARKER_V1 = "ConfigLoom storage v1\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);
    private static final byte[] MARKER_V2 = "ConfigLoom storage v2\n".getBytes(java.nio.charset.StandardCharsets.UTF_8);

    private final Path path;
    private final FileChannel channel;
    private final FileLock lock;
    private StoreLayout layout;

    private DataRoot(Path path, StoreLayout layout, FileChannel channel, FileLock lock) {
        this.path = path;
        this.layout = layout;
        this.channel = channel;
        this.lock = lock;
    }

    public static DataRoot open(Path path, StoreLayout fresh) throws IOException {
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
            StoreLayout detected = StoreLayout.detect(path);
            var root = new DataRoot(path, detected != null ? detected : fresh, channel, lock);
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

    public StoreLayout layout() {
        return layout;
    }

    public Path journalV1() {
        return path.resolve("revisions.v1.log");
    }

    public Path journalV2() {
        return path.resolve("revisions.v2.log");
    }

    public Path layersV2() {
        return path.resolve("layers.v2.log");
    }

    public Path observations() {
        return path.resolve("subscriptions");
    }

    private Path markerV1() {
        return path.resolve("storage.v1");
    }

    private Path markerV2() {
        return path.resolve("storage.v2");
    }

    private void validate() throws IOException {
        switch (layout) {
            case V1 -> {
                if (!Files.exists(markerV1())) return;
                requireMarker(markerV1(), MARKER_V1);
                if (!Files.isRegularFile(journalV1()) || !Files.isDirectory(observations())) {
                    throw new IOException("initialized ConfigLoom storage is missing required files");
                }
            }
            case V2 -> {
                if (!Files.exists(markerV2())) return;
                requireMarker(markerV2(), MARKER_V2);
                if (!Files.isRegularFile(journalV2()) || !Files.isRegularFile(layersV2())
                        || !Files.isDirectory(observations())) {
                    throw new IOException("initialized ConfigLoom storage is missing required files");
                }
            }
        }
    }

    private static void requireMarker(Path marker, byte[] expected) throws IOException {
        if (Files.size(marker) != expected.length || !java.util.Arrays.equals(Files.readAllBytes(marker), expected)) {
            throw new IOException("unknown ConfigLoom storage marker");
        }
    }

    public void initializeMarker() throws IOException {
        switch (layout) {
            case V1 -> {
                if (!Files.exists(markerV1())) FilesV1.replace(markerV1(), MARKER_V1, () -> {});
            }
            case V2 -> {
                if (!Files.exists(markerV2())) FilesV1.replace(markerV2(), MARKER_V2, () -> {});
            }
        }
    }

    /**
     * Commits the v2 layout: the marker is replaced atomically and the directory is synced.
     * After this returns, the v2 journals are authoritative and the v1 files may be removed.
     */
    public void commitV2() throws IOException {
        FilesV1.replace(markerV2(), MARKER_V2, () -> {});
        layout = StoreLayout.V2;
    }

    /** Removes v1 leftovers; idempotent, also used to finish an interrupted upgrade cleanup. */
    public void cleanV1() throws IOException {
        boolean removed = Files.deleteIfExists(markerV1());
        removed |= Files.deleteIfExists(journalV1());
        if (removed) FilesV1.forceDirectory(path);
    }

    @Override
    public void close() throws IOException {
        try (channel) {
            lock.release();
        }
    }
}

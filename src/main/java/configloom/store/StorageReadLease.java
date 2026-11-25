package configloom.store;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class StorageReadLease implements AutoCloseable {
    private final FileChannel channel;
    private final FileLock lock;

    private StorageReadLease(FileChannel channel, FileLock lock) {
        this.channel = channel;
        this.lock = lock;
    }

    public static StorageReadLease open(Path data) throws IOException {
        if (!Files.isDirectory(data)) throw new IOException("audit directory does not exist");
        Path existing = data.resolve("broker.lock");
        if (!Files.exists(existing)) return new StorageReadLease(null, null);
        FileChannel channel = FileChannel.open(existing, StandardOpenOption.READ);
        try {
            FileLock lock = channel.tryLock(0, Long.MAX_VALUE, true);
            if (lock == null) throw new IOException("data directory is in use, inspect a stopped copy");
            return new StorageReadLease(channel, lock);
        } catch (IOException | OverlappingFileLockException failure) {
            IOException problem = failure instanceof IOException error ? error
                    : new IOException("data directory is in use, inspect a stopped copy", failure);
            try {
                channel.close();
            } catch (IOException close) {
                problem.addSuppressed(close);
            }
            throw problem;
        }
    }

    @Override
    public void close() throws IOException {
        if (channel != null) {
            try (channel) {
                lock.release();
            }
        }
    }
}

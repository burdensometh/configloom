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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Append-only revision journal with group commit.
 *
 * <p>Concurrently staged frames are coalesced into one durable batch: a single leader writes the
 * whole run of frames and performs one {@code force(true)} for all of them, and every caller in
 * the batch is released only after that force completes. A burst of activations from independent
 * tenants therefore costs one physical sync instead of one per activation.
 *
 * <p>Aggregation is bounded on both sides. A leader admits stragglers for at most
 * {@link #BATCH_WINDOW_NANOS} before forcing, and a caller that arrives while a batch is already
 * being forced is admitted to the next wave, so its wait is at most one in-flight force plus one
 * admission window. A wave is capped at {@link #MAX_BATCH_FRAMES} frames so one huge burst cannot
 * starve later callers or grow the write buffer without bound.
 *
 * <p>Durability and failure semantics are unchanged per caller: a frame is reported durable only
 * after the force that contained it returned; an error while writing or forcing fails the leader
 * and every waiter of that wave, none of the failed frames are published to {@link #end}, and
 * frames staged behind a failed wave are failed too so no caller waits forever. {@link #end} only
 * advances after a force, so recovery still sees either a whole wave or none of it.
 */
public final class RevisionJournal {
    public interface Visitor {
        void observed(Revision revision) throws IOException;
    }

    public record Scan(long frames, long completeBytes, long fileBytes) {
        public long incompleteBytes() {
            return fileBytes - completeBytes;
        }
    }

    public static final int MAX_RECORD = 16 * 1024 * 1024;
    private static final int HEADER = 8;
    private static final int MAGIC = 0x434c5231;

    /**
     * Upper bound a leader waits for a companion before forcing a lone frame. A wave with more than
     * one frame forces without waiting, so this delay is paid at most once per burst.
     */
    static final long BATCH_WINDOW_NANOS = TimeUnit.MICROSECONDS.toNanos(1000);
    /** Caps one wave so a huge burst cannot grow the write buffer or starve later callers. */
    static final int MAX_BATCH_FRAMES = 256;

    private final Path path;
    private final Boundary boundary;
    private final Metrics metrics;
    private final boolean groupCommit;
    private long end;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final ArrayDeque<Ticket> staged = new ArrayDeque<>();
    private boolean leading;

    private static final class Ticket {
        private final byte[] frame;
        private boolean done;
        private IOException failure;

        Ticket(byte[] frame) {
            this.frame = frame;
        }
    }

    public RevisionJournal(Path path, Boundary boundary, Metrics metrics, Visitor visitor) throws IOException {
        this(path, boundary, metrics, visitor, true);
    }

    public RevisionJournal(Path path, Boundary boundary, Metrics metrics, Visitor visitor, boolean groupCommit)
            throws IOException {
        this.path = path;
        this.boundary = boundary;
        this.metrics = metrics;
        this.groupCommit = groupCommit;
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

    private static Scan scan(FileChannel file, Visitor visitor) throws IOException {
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
                byte[] bytes = FilesV1.openFrame(contents, length);
                visitor.observed(Revision.parse(FilesV1.parseCanonical(bytes)));
            } catch (IOException | IllegalArgumentException damaged) {
                throw new IOException("revision record at " + position + ": " + damaged.getMessage(), damaged);
            }
            position += length + FilesV1.FRAME_OVERHEAD;
            records++;
        }
        if (file.size() != size) throw new IOException("revision journal changed during scan");
        return new Scan(records, position, size);
    }

    /** Appends one revision frame and returns once it is durable, possibly sharing one force. */
    public void append(byte[] record) throws IOException {
        if (record.length == 0 || record.length > MAX_RECORD) {
            throw new IllegalArgumentException("revision exceeds maximum disk format frame");
        }
        Ticket ticket = new Ticket(FilesV1.frame(record));
        if (!groupCommit) {
            appendSolo(ticket);
            return;
        }
        boolean leader = false;
        lock.lock();
        try {
            staged.addLast(ticket);
            changed.signalAll();
            if (!leading) {
                // Claim leadership together with staging, so exactly one caller leads at a time.
                leading = true;
                leader = true;
            } else {
                while (!ticket.done) changed.awaitUninterruptibly();
            }
        } finally {
            lock.unlock();
        }
        if (leader) {
            lead();
        } else if (ticket.failure != null) {
            throw new IOException(ticket.failure.getMessage(), ticket.failure);
        }
    }

    /**
     * Legacy comparison path: serialize appends and force each record on its own, exactly like the
     * pre-group-commit journal. Kept behind {@code revisions.group.commit=false} so the benchmark can
     * measure the same workload with and without aggregation.
     */
    private void appendSolo(Ticket ticket) throws IOException {
        lock.lock();
        try {
            IOException failure = run(List.of(ticket));
            if (failure != null) throw failure;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Leader path: admit a wave, write it, force once, release its waiters, then repeat while work
     * remains. Leadership is released under the lock once the queue is empty, so no staged frame is
     * ever orphaned and a departing leader never races a new arrival.
     */
    private void lead() throws IOException {
        boolean handedOff = false;
        try {
            for (;;) {
                List<Ticket> wave = new ArrayList<>();
                lock.lock();
                try {
                    if (staged.isEmpty()) {
                        leading = false;
                        changed.signalAll();
                        handedOff = true;
                        return;
                    }
                    // Each wave debounces independently: wait for a companion, then force.
                    admit(wave);
                } finally {
                    lock.unlock();
                }
                IOException failure = run(wave);
                List<Ticket> dropped = List.of();
                lock.lock();
                try {
                    if (failure != null) {
                        // Nothing in this wave is durable; also fail anything admitted behind it.
                        dropped = new ArrayList<>(staged);
                        staged.clear();
                        leading = false;
                        handedOff = true;
                    }
                    for (Ticket ticket : wave) {
                        ticket.failure = failure;
                        ticket.done = true;
                    }
                    for (Ticket ticket : dropped) {
                        ticket.failure = failure;
                        ticket.done = true;
                    }
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
                if (failure != null) throw failure;
            }
        } finally {
            // A leader that leaves without handing off (for example an unexpected runtime fault)
            // must not strand its waiters: fail everything still staged and let the next caller lead.
            if (!handedOff) abandon(new IOException("revision journal leader stopped unexpectedly"));
        }
    }

    private void abandon(IOException failure) {
        lock.lock();
        try {
            if (!leading) return;
            leading = false;
            for (Ticket ticket : staged) {
                ticket.failure = failure;
                ticket.done = true;
            }
            staged.clear();
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Caller holds {@link #lock}; takes a bounded prefix of the staged queue. A wave that already has
     * more than one frame forces immediately; a lone frame waits up to {@link #BATCH_WINDOW_NANOS} for
     * a companion and then flushes, so the aggregation delay is paid once per burst, not per record.
     */
    private void admit(List<Ticket> wave) {
        long deadline = System.nanoTime() + BATCH_WINDOW_NANOS;
        while (staged.size() == 1) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) break;
            try {
                // Release the lock while waiting so other callers can stage into this same wave.
                changed.await(remaining, TimeUnit.NANOSECONDS);
            } catch (InterruptedException interrupted) {
                // The leader still owes its wave a force; stop aggregating and flush what it has.
                Thread.currentThread().interrupt();
                break;
            }
        }
        int limit = Math.min(staged.size(), MAX_BATCH_FRAMES);
        for (int i = 0; i < limit; i++) wave.add(staged.pollFirst());
    }

    private IOException run(List<Ticket> wave) {
        int bytes = 0;
        for (Ticket ticket : wave) bytes += ticket.frame.length;
        var buffer = ByteBuffer.allocate(bytes);
        for (Ticket ticket : wave) buffer.put(ticket.frame);
        buffer.flip();
        long position = end;
        try (var file = FileChannel.open(path, StandardOpenOption.WRITE)) {
            if (file.size() != position) throw new IOException("revision journal length changed unexpectedly");
            FilesV1.write(file, buffer, position);
            boundary.at(Boundary.Point.REVISION_BEFORE_FORCE);
            file.force(true);
            end = position + bytes;
            metrics.increment(Metrics.Count.REVISION_FORCES);
            metrics.add(Metrics.Count.REVISION_RECORDS, wave.size());
            metrics.increment(Metrics.Count.COMMIT_BATCHES);
            boundary.at(Boundary.Point.REVISION_AFTER_FORCE);
            return null;
        } catch (IOException failure) {
            return failure;
        }
    }
}

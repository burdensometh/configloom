package configloom.store;

import configloom.Boundary;
import configloom.Json;
import configloom.Metrics;
import configloom.observe.SubscriberKey;
import configloom.observe.SubscriptionState;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public final class ObservationStore {
    public enum Change { REGISTER, OFFER, ACK, REBIND }

    private static final int MAGIC = 0x434c4331;
    private static final int MAX_BYTES = 16_384;
    private static final String SUFFIX = ".cursor";

    private final Path directory;
    private final Boundary boundary;
    private final Metrics metrics;

    public ObservationStore(Path directory, Boundary boundary, Metrics metrics) throws IOException {
        this.directory = directory;
        this.boundary = boundary;
        this.metrics = metrics;
        FilesV1.directory(directory);
    }

    public List<SubscriptionState> load(int limit) throws IOException {
        return inspect(directory, limit);
    }

    public static List<SubscriptionState> inspect(Path directory, int limit) throws IOException {
        if (!Files.isDirectory(directory)) throw new IOException("observation directory is missing");
        if (limit < 1) throw new IllegalArgumentException("invalid observation record limit");
        var result = new ArrayList<SubscriptionState>();
        try (var tenants = Files.list(directory)) {
            for (Path tenant : tenants.filter(Files::isDirectory).sorted().toList()) {
                try (var records = Files.list(tenant)) {
                    var candidates = records.filter(path -> path.getFileName().toString().endsWith(SUFFIX))
                            .sorted().limit(limit - result.size() + 1L).toList();
                    for (Path path : candidates) {
                        if (result.size() == limit) throw new IOException("persisted subscriptions exceed limit");
                        result.add(read(directory, path));
                    }
                }
            }
        }
        return List.copyOf(result);
    }

    private static SubscriptionState read(Path directory, Path path) throws IOException {
        try {
            long size = Files.size(path);
            if (size < 17 || size > MAX_BYTES) throw new IOException("invalid cursor file size");
            var data = ByteBuffer.wrap(Files.readAllBytes(path));
            if (data.getInt() != MAGIC || data.getInt() != FilesV1.VERSION) {
                throw new IOException("unsupported cursor header");
            }
            int length = data.getInt();
            if (length <= 0 || length != data.remaining() - Integer.BYTES) {
                throw new IOException("invalid cursor length");
            }
            var state = SubscriptionState.parse(FilesV1.parseCanonical(FilesV1.openFrame(data, length)));
            if (!path.equals(path(directory, state.subscriber()))) throw new IOException("cursor file does not match subscriber");
            return state;
        } catch (IOException | IllegalArgumentException failure) {
            throw new IOException("reading cursor " + path + ": " + failure.getMessage(), failure);
        }
    }

    private static Path path(Path directory, SubscriberKey key) {
        return directory.resolve(key.tenant().value()).resolve(key.id() + SUFFIX);
    }

    public void write(SubscriptionState state, Change change) throws IOException {
        byte[] bytes = FilesV1.frame(Json.bytes(state.json()));
        byte[] record = ByteBuffer.allocate(8 + bytes.length).putInt(MAGIC).putInt(FilesV1.VERSION).put(bytes).array();
        if (record.length > MAX_BYTES) throw new IOException("cursor record exceeds limit");
        Path path = path(directory, state.subscriber());
        FilesV1.directory(path.getParent());
        FilesV1.replace(path, record, () -> {
            switch (change) {
                case REGISTER -> boundary.at(Boundary.Point.REGISTER_BEFORE_REPLACE);
                case ACK -> boundary.at(Boundary.Point.ACK_BEFORE_REPLACE);
                case REBIND -> boundary.at(Boundary.Point.REBIND_BEFORE_REPLACE);
                case OFFER -> {}
            }
        });
        metrics.increment(Metrics.Count.CURSOR_WRITES);
        switch (change) {
            case REGISTER -> boundary.at(Boundary.Point.REGISTER_AFTER_REPLACE);
            case ACK -> boundary.at(Boundary.Point.ACK_AFTER_REPLACE);
            case REBIND -> boundary.at(Boundary.Point.REBIND_AFTER_REPLACE);
            case OFFER -> {}
        }
    }
}

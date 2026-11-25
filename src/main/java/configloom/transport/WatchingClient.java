package configloom.transport;

import configloom.catalog.ContextKey;
import configloom.observe.SubscriberKey;
import configloom.store.AppliedFile;

import java.io.IOException;
import java.util.Optional;

public final class WatchingClient {
    public record Applied(ConfigClient.Delivery delivery, ConfigClient.Ack receipt, boolean changedLocalSnapshot) {}

    private final ConfigClient client;
    private final SubscriberKey key;
    private final ContextKey context;
    private final AppliedFile file;

    public WatchingClient(ConfigClient client, SubscriberKey key, ContextKey context, AppliedFile file) {
        this.client = client;
        this.key = key;
        this.context = context;
        this.file = file;
    }

    public Optional<Applied> applyNext(long waitMs) throws IOException, InterruptedException {
        client.register(key, context);
        var pending = client.poll(key, waitMs);
        if (pending.isEmpty()) return Optional.empty();
        var delivery = pending.orElseThrow();
        boolean changed = file.apply(delivery);
        var receipt = client.ack(key, delivery.offer());
        return Optional.of(new Applied(delivery, receipt, changed));
    }
}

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
    private ContextKey context;
    private final AppliedFile file;

    public WatchingClient(ConfigClient client, SubscriberKey key, ContextKey context, AppliedFile file) {
        this.client = client;
        this.key = key;
        this.context = context;
        this.file = file;
    }

    public synchronized ContextKey context() {
        return context;
    }

    /**
     * Switches the observed context while keeping the subscriber id. The local
     * snapshot is left intact until the first observation under the new binding
     * replaces it as one atomic write.
     */
    public synchronized ConfigClient.Rebinding rebind(ContextKey target, String requestKey)
            throws IOException, InterruptedException {
        var result = client.rebind(key, target, requestKey);
        file.rebind(target);
        context = target;
        return result;
    }

    public synchronized Optional<Applied> applyNext(long waitMs) throws IOException, InterruptedException {
        client.register(key, context);
        var pending = client.poll(key, waitMs);
        if (pending.isEmpty()) return Optional.empty();
        var delivery = pending.orElseThrow();
        boolean changed = file.apply(delivery);
        var receipt = client.ack(key, delivery.offer());
        return Optional.of(new Applied(delivery, receipt, changed));
    }
}

package configloom.transport;

import configloom.Problem;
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
    private final boolean delta;

    public WatchingClient(ConfigClient client, SubscriberKey key, ContextKey context, AppliedFile file) {
        this(client, key, context, file, false);
    }

    public WatchingClient(ConfigClient client, SubscriberKey key, ContextKey context, AppliedFile file, boolean delta) {
        this.client = client;
        this.key = key;
        this.context = context;
        this.file = file;
        this.delta = delta;
    }

    public Optional<Applied> applyNext(long waitMs) throws IOException, InterruptedException {
        client.register(key, context);
        if (!delta) {
            var pending = client.poll(key, waitMs);
            if (pending.isEmpty()) return Optional.empty();
            return Optional.of(apply(pending.orElseThrow()));
        }
        var negotiated = client.pollDelta(key, waitMs);
        if (negotiated.isEmpty()) return Optional.empty();
        ConfigClient.Document baseline = currentBaseline();
        var delivery = negotiated.orElseThrow();
        if (delivery.deltaEncoded() && baseline == null) {
            // The local baseline is gone or only half applied: recover the same offer in full.
            delivery = asDelta(client.fetch(key));
        }
        try {
            return Optional.of(apply(delivery.asFullDelivery(baseline)));
        } catch (IllegalArgumentException | Problem conflict) {
            // The held baseline no longer rebuilds the target: fetch the same logical offer in full.
            if (!delivery.deltaEncoded()) throw conflict;
            var recovered = asDelta(client.fetch(key));
            if (!recovered.offer().token().equals(delivery.offer().token())) {
                throw new IOException("full recovery returned a different offer token");
            }
            return Optional.of(apply(recovered.asFullDelivery(baseline)));
        }
    }

    private static ConfigClient.DeltaDelivery asDelta(ConfigClient.Delivery full) {
        return new ConfigClient.DeltaDelivery(full.offer(), Optional.empty(), Optional.of(full.document()));
    }

    private Applied apply(ConfigClient.Delivery delivery) throws IOException, InterruptedException {
        boolean changed = file.apply(delivery);
        var receipt = client.ack(key, delivery.offer());
        return new Applied(delivery, receipt, changed);
    }

    private ConfigClient.Document currentBaseline() {
        try {
            var applied = file.read();
            return applied == null ? null : applied.document();
        } catch (IOException unreadable) {
            // A torn or identity-inconsistent snapshot is treated as a lost baseline and recovered
            // through a full fetch rather than blocking the subscription.
            return null;
        }
    }
}

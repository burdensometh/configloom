package configloom;

import configloom.catalog.Scope;
import configloom.observe.SubscriberKey;
import configloom.transport.ConfigClient;
import configloom.transport.WatchingClient;
import configloom.store.AppliedFile;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;

import static configloom.Support.*;

/** End-to-end v2 demonstration: delta negotiation, full fallback, recovery and a single ACK. */
public final class DeltaDemo {
    private DeltaDemo() {}

    public static void main(String[] args) throws Exception {
        URI origin = URI.create(args[0]);
        Path files = Path.of(args[1]);
        var key = new SubscriberKey(EAST, "delta-api");
        var snapshot = new AppliedFile(files.resolve("east-delta.json"), key, API);
        try (var admin = new ConfigClient(origin); var client = new ConfigClient(origin)) {
            publish(admin, EAST, 0, "seed",
                    edit(Scope.tenant(), "timeout", 10),
                    edit(Scope.tenant(), "retries", 3),
                    edit(Scope.environment("prod"), "region", "local"));

            // The first offer has no confirmed baseline: the server answers in FULL.
            var watcher = new WatchingClient(client, key, API, snapshot, true);
            var first = watcher.applyNext(0).orElseThrow();
            equal(1L, first.delivery().offer().revision());
            equal(1L, metric(client, "delta_fallbacks"));
            System.out.printf("first-offer revision=%d representation=FULL%n", first.delivery().offer().revision());

            publish(admin, EAST, 1, "change",
                    edit(Scope.tenant(), "timeout", 20),
                    operation(Scope.tenant(), "retries", "DROP"),
                    edit(Scope.application(API), "region", "edge"));
            var second = watcher.applyNext(0).orElseThrow();
            equal(2L, second.delivery().offer().revision());
            var stored = snapshot.read().document();
            equal(20L, Json.integer(value(stored, "timeout")));
            check(!stored.fields().containsKey("retries"), "removal not rebuilt");
            equal("APPLICATION", winner(stored, "region"));
            System.out.printf("delta-offer revision=%d rebuilt-fields=%d digest=%s%n",
                    second.delivery().offer().revision(), stored.fields().size(), stored.digest());

            // Lose the local baseline while a fresh offer is pending, then recover the same token.
            publish(admin, EAST, 2, "again", edit(Scope.tenant(), "timeout", 30));
            var pending = client.pollDelta(key, 0).orElseThrow();
            check(pending.deltaEncoded(), "expected a delta against the confirmed cursor");
            Files.delete(files.resolve("east-delta.json"));
            var recovered = client.fetch(key);
            equal(pending.offer().token(), recovered.offer().token());
            equal(pending.offer().revision(), recovered.offer().revision());
            equal(30L, Json.integer(value(recovered.document(), "timeout")));
            snapshot.apply(recovered);
            client.ack(key, recovered.offer());
            equal(true, client.ack(key, recovered.offer()).replayed());
            check(client.pollDelta(key, 0).isEmpty(), "target acknowledged twice");
            System.out.printf("recovered token=%s revision=%d acks=1 (replay idempotent)%n",
                    recovered.offer().token().substring(0, 12), recovered.offer().revision());
        }
        System.out.println("DELTA DEMO PASS");
    }
}

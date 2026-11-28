package configloom;

import configloom.catalog.Scope;
import configloom.observe.DocumentDelta;
import configloom.observe.Offer;
import configloom.observe.SubscriberKey;
import configloom.store.AppliedFile;
import configloom.transport.ConfigClient;
import configloom.transport.WatchingClient;

import java.nio.file.Path;
import java.util.List;

import static configloom.Support.*;

public final class DeltaTest {
    private DeltaTest() {}

    public static void main(String[] selected) throws Exception {
        var names = List.of(selected);
        int passed = 0;
        for (var test : List.of(
                new ConfigLoomTest.Case("delta-v1-clients-keep-full-documents", DeltaTest::v1Unchanged),
                new ConfigLoomTest.Case("delta-rebuilds-removal-type-and-origin", DeltaTest::rebuild),
                new ConfigLoomTest.Case("delta-captures-origin-only-change", DeltaTest::originOnly),
                new ConfigLoomTest.Case("delta-first-offer-falls-back-to-full", DeltaTest::firstFull),
                new ConfigLoomTest.Case("delta-fetch-recovers-lost-baseline", DeltaTest::lostBaseline),
                new ConfigLoomTest.Case("delta-half-applied-recovers-and-acks-once", DeltaTest::halfApplied),
                new ConfigLoomTest.Case("delta-pending-survives-restart", DeltaTest::restart),
                new ConfigLoomTest.Case("delta-and-full-share-one-token-one-ack", DeltaTest::singleAck),
                new ConfigLoomTest.Case("delta-fetch-at-watermark-represents-cursor", DeltaTest::atWatermark),
                new ConfigLoomTest.Case("delta-watching-client-rebuilds-snapshot", DeltaTest::watcher),
                new ConfigLoomTest.Case("delta-watcher-recovers-corrupt-snapshot", DeltaTest::watcherRecovery),
                new ConfigLoomTest.Case("delta-tampering-is-rejected", DeltaTest::tamper))) {
            if (names.isEmpty() || names.contains(test.name())) {
                test.action().run();
                passed++;
                System.out.println("PASS " + test.name());
            }
        }
        check(passed > 0, "no test matched");
        System.out.println("PASS total=" + passed);
    }

    /** Old v1 clients never ask for deltas and keep receiving complete documents. */
    private static void v1Unchanged() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "legacy");
            client.register(key, API);
            publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            var first = client.poll(key, 0).orElseThrow();
            equal(1L, first.offer().revision());
            equal(1L, Json.integer(value(first.document(), "x")));
            client.ack(key, first.offer());
            publish(client, EAST, 1, "r2", edit(Scope.tenant(), "x", 2));
            var second = client.poll(key, 0).orElseThrow();
            equal(2L, second.offer().revision());
            equal(2L, Json.integer(value(second.document(), "x")));
            equal(0L, metric(client, "delta_deliveries"));
        }
    }

    /** A delta reconstructs removals, type changes and origin changes, and hashes to the target. */
    private static void rebuild() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "reader");
            client.register(key, API);
            publish(client, EAST, 0, "r1",
                    edit(Scope.tenant(), "gone", 1),
                    edit(Scope.tenant(), "typed", 7),
                    edit(Scope.environment("prod"), "moved", "env"),
                    edit(Scope.tenant(), "kept", "same"));
            var base = confirm(client, key);
            equal(1L, base.revision());

            publish(client, EAST, 1, "r2",
                    operation(Scope.tenant(), "gone", "DROP"),
                    edit(Scope.tenant(), "typed", "now-text"),
                    edit(Scope.application(API), "moved", "app"),
                    edit(Scope.tenant(), "kept", "same"),
                    edit(Scope.tenant(), "added", true));
            var delivery = client.pollDelta(key, 0).orElseThrow();
            check(delivery.deltaEncoded(), "expected a negotiated delta");
            DocumentDelta delta = delivery.delta().orElseThrow();
            equal(List.of("gone"), delta.removed());
            equal(java.util.Set.of("typed", "moved", "added"), delta.changed().keySet());
            equal(base.digest(), delta.baselineDigest());
            equal(delivery.offer().digest(), delta.targetDigest());

            var rebuilt = delivery.reconstruct(base);
            var target = document(client, API, 2L);
            equal(target.digest(), rebuilt.digest());
            equal(Json.stringify(target.fields()), Json.stringify(rebuilt.fields()));
            check(!rebuilt.fields().containsKey("gone"), "removed key survived rebuild");
            equal("now-text", Json.string(value(rebuilt, "typed")));
            equal(true, value(rebuilt, "added"));
            equal("APPLICATION", winner(rebuilt, "moved"));
            equal("ENVIRONMENT", winner(base, "moved"));
            check(!rebuilt.fields().equals(base.fields()), "unchanged document reported as change");

            var receipt = client.ack(key, delivery.offer());
            equal(false, receipt.replayed());
            equal(delivery.offer(), client.state(key).cursor().applied());
            equal(1L, metric(client, "delta_deliveries"));
            equal(0L, metric(client, "delta_fallbacks"));
            check(client.pollDelta(key, 0).isEmpty(), "another offer issued at the same head");
        }
    }

    /** Same scalar value from a different winning layer still changes the delta and the digest. */
    private static void originOnly() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "reader");
            client.register(key, API);
            publish(client, EAST, 0, "r1", edit(Scope.environment("prod"), "x", 42));
            var base = confirm(client, key);
            equal("ENVIRONMENT", winner(base, "x"));

            publish(client, EAST, 1, "r2", edit(Scope.application(API), "x", 42));
            var delivery = client.pollDelta(key, 0).orElseThrow();
            DocumentDelta delta = delivery.delta().orElseThrow();
            check(delta.changed().containsKey("x"), "origin-only change missing from delta");
            equal(0, delta.removed().size());

            var rebuilt = delivery.reconstruct(base);
            var target = document(client, API, 2L);
            equal(target.digest(), rebuilt.digest());
            check(!base.digest().equals(target.digest()), "origin change did not move the digest");
            equal("APPLICATION", winner(rebuilt, "x"));
            equal(42L, Json.integer(value(rebuilt, "x")));
            client.ack(key, delivery.offer());
        }
    }

    /** A subscription without a confirmed baseline cannot delta and receives a full document. */
    private static void firstFull() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "fresh");
            client.register(key, API);
            publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            var delivery = client.pollDelta(key, 0).orElseThrow();
            check(!delivery.deltaEncoded(), "first offer must be a full representation");
            check(delivery.document().isPresent(), "full delivery missing document");
            equal(1L, delivery.document().orElseThrow().revision());
            client.ack(key, delivery.offer());
            equal(1L, metric(client, "delta_fallbacks"));
        }
    }

    /** Losing the local baseline: fetching the same logical offer returns its full representation. */
    private static void lostBaseline() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "reader");
            var applied = new AppliedFile(dir.root.resolve("applied.json"), key, API);
            client.register(key, API);
            publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            var first = client.poll(key, 0).orElseThrow();
            applied.apply(first);
            client.ack(key, first.offer());
            publish(client, EAST, 1, "r2", edit(Scope.tenant(), "x", 2));

            var delta = client.pollDelta(key, 0).orElseThrow();
            Offer token = delta.offer();
            check(delta.deltaEncoded(), "second offer should be delta encoded");
            // Simulate losing the local baseline snapshot entirely.
            java.nio.file.Files.delete(dir.root.resolve("applied.json"));
            var recovered = client.fetch(key);
            equal(token, recovered.offer());
            equal(2L, recovered.document().revision());
            equal(token.digest(), recovered.document().digest());
            check(applied.apply(recovered), "full recovery should write the snapshot");
            var ack = client.ack(key, token);
            equal(token, ack.cursor().applied());
            // The token is now confirmed; re-acknowledging replays instead of moving the watermark.
            equal(true, client.ack(key, token).replayed());
        }
    }

    /** A half-applied delta is repaired through fetch; the target is acknowledged exactly once. */
    private static void halfApplied() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "reader");
            client.register(key, API);
            publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            confirm(client, key);
            publish(client, EAST, 1, "r2", edit(Scope.tenant(), "x", 2));
            var delta = client.pollDelta(key, 0).orElseThrow();
            Offer token = delta.offer();
            check(delta.deltaEncoded(), "expected delta before recovery");

            // Client crashes after receiving but before persisting/applying: no ACK was sent.
            var again = client.fetchDelta(key);
            equal(token, again.offer());
            check(again.deltaEncoded(), "server still holds the confirmed baseline and can re-delta");

            // Now the client also loses its local baseline and must get the full offer, same token.
            var full = client.fetch(key);
            equal(token, full.offer());
            equal(2L, Json.integer(value(full.document(), "x")));
            var ack = client.ack(key, token);
            equal(false, ack.replayed());
            // The target is confirmed exactly once; a repeated ACK is an idempotent replay, not a new watermark.
            equal(true, client.ack(key, token).replayed());
            equal(2L, client.state(key).cursor().applied().revision());
        }
    }

    /** A pending delta offer survives a restart and keeps its token across relay replacement. */
    private static void restart() throws Exception {
        try (var dir = new Scratch()) {
            var key = new SubscriberKey(EAST, "reader");
            Offer token;
            try (var run = server(dir.root.resolve("state"), Boundary.NONE);
                 var client = new ConfigClient(run.uri())) {
                client.register(key, API);
                publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
                confirm(client, key);
                publish(client, EAST, 1, "r2", edit(Scope.tenant(), "x", 2));
                token = client.pollDelta(key, 0).orElseThrow().offer();
            }
            try (var run = server(dir.root.resolve("state"), Boundary.NONE);
                 var client = new ConfigClient(run.uri())) {
                var replay = client.fetchDelta(key);
                equal(token, replay.offer());
                check(replay.deltaEncoded(), "persisted cursor still supports a delta replay");
                var rebuilt = replay.reconstruct(document(client, API, 1L));
                equal(token.digest(), rebuilt.digest());
                client.ack(key, token);
                equal(2L, client.state(key).cursor().applied().revision());
            }
        }
    }

    /** FULL and DELTA representations of one pending offer share the token and a single ACK. */
    private static void singleAck() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "reader");
            client.register(key, API);
            publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            confirm(client, key);
            publish(client, EAST, 1, "r2", edit(Scope.tenant(), "x", 2));

            var full = client.fetch(key);
            var delta = client.fetchDelta(key);
            equal(full.offer(), delta.offer());
            equal(full.offer().token(), delta.offer().token());
            var rebuilt = delta.reconstruct(document(client, API, 1L));
            equal(full.document().digest(), rebuilt.digest());

            client.ack(key, delta.offer());
            equal(true, client.ack(key, full.offer()).replayed());
            check(client.poll(key, 0).isEmpty(), "confirmed offer still pending");
        }
    }

    /** The delta-aware watching client rebuilds a full snapshot and stores it atomically. */
    private static void watcher() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "api");
            Path snapshot = dir.root.resolve("east.json");
            var file = new AppliedFile(snapshot, key, API);
            var watcher = new WatchingClient(client, key, API, file, true);

            publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1), edit(Scope.tenant(), "masked", true));
            var first = watcher.applyNext(0).orElseThrow();
            check(!first.delivery().document().fields().isEmpty(), "first snapshot must be full");
            publish(client, EAST, 1, "r2", edit(Scope.tenant(), "x", 2),
                    operation(Scope.tenant(), "masked", "DROP"));
            var second = watcher.applyNext(0).orElseThrow();
            equal(2L, second.delivery().offer().revision());
            var stored = file.read();
            equal(second.delivery().offer(), stored.offer());
            equal(2L, Json.integer(value(stored.document(), "x")));
            check(!stored.document().fields().containsKey("masked"), "drop not rebuilt into snapshot");
            check(watcher.applyNext(0).isEmpty(), "idle watcher produced a write");
        }
    }

    /** A corrupted local snapshot makes the watcher silently re-fetch the same offer in full. */
    private static void watcherRecovery() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "api");
            Path snapshot = dir.root.resolve("east.json");
            var file = new AppliedFile(snapshot, key, API);
            var watcher = new WatchingClient(client, key, API, file, true);

            publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            watcher.applyNext(0).orElseThrow();
            publish(client, EAST, 1, "r2", edit(Scope.tenant(), "x", 2));

            // The next delta is pending on the server. Replace the local snapshot with an honest but
            // different document, so delta reconstruction can no longer match the negotiated baseline.
            var stored = file.read();
            var wrongFields = new java.util.TreeMap<String, Object>(stored.document().fields());
            var origin = Json.map(wrongFields.get("x")).get("origin");
            wrongFields.put("x", Json.object("present", true, "value", 999, "origin", origin));
            var wrongBody = Json.object("context", API.json(), "fields", wrongFields);
            var wrongDoc = new ConfigClient.Document(stored.document().revision(), Json.digest(wrongBody), wrongBody);
            java.nio.file.Files.write(snapshot, Json.bytes(Json.object("version", 1, "id", key.id(),
                    "offer", stored.offer().json(), "document", wrongDoc.json())));

            var recovered = watcher.applyNext(0).orElseThrow();
            equal(2L, recovered.delivery().offer().revision());
            equal(2L, Json.integer(value(file.read().document(), "x")));
            equal(recovered.delivery().offer(), client.state(key).cursor().applied());
            check(client.pollDelta(key, 0).isEmpty(), "recovery left the offer pending");
        }
    }

    /** A corrupt baseline cannot be tricked into accepting a rebuilt document. */
    private static void tamper() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "reader");
            client.register(key, API);
            publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            var base = confirm(client, key);
            publish(client, EAST, 1, "r2", edit(Scope.tenant(), "x", 2));
            var delivery = client.pollDelta(key, 0).orElseThrow();

            // A genuinely different document body carries its own honest digest, which the delta
            // negotiated against the confirmed baseline must refuse.
            var tamperedFields = new java.util.TreeMap<String, Object>(base.fields());
            var origin = Json.map(tamperedFields.get("x")).get("origin");
            tamperedFields.put("x", Json.object("present", true, "value", 999, "origin", origin));
            var fakeBody = Json.map(Json.parse(Json.stringify(
                    Json.object("context", base.context().json(), "fields", tamperedFields))));
            var fake = new ConfigClient.Document(base.revision(), Json.digest(fakeBody), fakeBody);
            try {
                delivery.reconstruct(fake);
                throw new AssertionError("accepted a baseline that does not match the negotiated digest");
            } catch (IllegalArgumentException expected) {
                check(!expected.getMessage().isBlank(), "missing baseline explanation");
            }

            // Replaying the honest baseline still reconstructs the exact target.
            var rebuilt = delivery.reconstruct(base);
            equal(delivery.offer().digest(), rebuilt.digest());
        }
    }

    /** At the confirmed watermark, fetch re-presents the current document without minting an offer. */
    private static void atWatermark() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var fresh = new SubscriberKey(EAST, "direct");
            client.register(fresh, API);
            publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            // A brand-new subscriber fetching directly still gets its first full offer.
            var first = client.fetch(fresh);
            equal(1L, first.offer().revision());
            client.ack(fresh, first.offer());

            var key = new SubscriberKey(EAST, "reader");
            client.register(key, API);
            var seeded = confirm(client, key);
            equal(1L, seeded.revision());
            long readerOffers = metric(client, "offers");
            var again = client.fetch(key);
            equal(client.state(key).cursor().applied(), again.offer());
            equal(seeded.digest(), again.document().digest());
            check(client.poll(key, 0).isEmpty(), "watermark fetch created a new offer");
            equal(readerOffers, metric(client, "offers"));
            // Re-acknowledging the represented cursor stays idempotent.
            equal(true, client.ack(key, again.offer()).replayed());
        }
    }

    private static ConfigClient.Document confirm(ConfigClient client, SubscriberKey key) throws Exception {
        var delivery = client.poll(key, 0).orElseThrow();
        client.ack(key, delivery.offer());
        return delivery.document();
    }
}

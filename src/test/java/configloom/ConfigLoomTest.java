package configloom;

import configloom.catalog.Scope;
import configloom.observe.SubscriberKey;
import configloom.observe.SubscriptionMode;
import configloom.store.AppliedFile;
import configloom.transport.ConfigClient;
import configloom.transport.LoopbackRelay;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static configloom.Support.*;

public final class ConfigLoomTest {
    private record Case(String name, Action action) {}

    public static void main(String[] selected) throws Exception {
        var filters = List.of(selected);
        int passed = 0;
        for (var test : List.of(
                new Case("json-canonical-exact", ConfigLoomTest::json),
                new Case("layer-mask-drop-null-isolation", ConfigLoomTest::layers),
                new Case("structured-source-graph", ConfigLoomTest::graph),
                new Case("candidate-context-error-aggregation", ConfigLoomTest::candidate),
                new Case("conditional-publish-and-receipt", ConfigLoomTest::publishReplay),
                new Case("concurrent-compare-and-swap", ConfigLoomTest::compete),
                new Case("revoke-source-only-and-etag", ConfigLoomTest::revokeSource),
                new Case("pending-offer-survives-restart", ConfigLoomTest::pending),
                new Case("ack-replay-and-late-token", ConfigLoomTest::ackReplay),
                new Case("unrelated-tenant-does-not-wake", ConfigLoomTest::waitTenant),
                new Case("activation-between-empty-and-wait", ConfigLoomTest::waitRace),
                new Case("revision-force-before-reply", ConfigLoomTest::force),
                new Case("durable-head-before-signal", ConfigLoomTest::lostSignal),
                new Case("offer-write-before-reply", ConfigLoomTest::offerFailure),
                new Case("ack-before-replace", () -> ackFailure(Boundary.Point.ACK_BEFORE_REPLACE)),
                new Case("ack-after-replace", () -> ackFailure(Boundary.Point.ACK_AFTER_REPLACE)),
                new Case("registration-move-before-reply", ConfigLoomTest::registrationFailure),
                new Case("one-data-root-owner", ConfigLoomTest::lock),
                new Case("relay-replacement-keeps-offer", ConfigLoomTest::relay),
                new Case("catch-up-delivers-each-change-in-order", ConfigLoomTest::catchUpOrder),
                new Case("catch-up-scanned-unchanged-keeps-cursor", ConfigLoomTest::catchUpCursor),
                new Case("catch-up-reconnects-pending-then-continues", ConfigLoomTest::catchUpReconnect),
                new Case("coalesce-still-merges-intermediate", ConfigLoomTest::coalesceStillMerges),
                new Case("catch-up-rejects-invalid-origin", ConfigLoomTest::catchUpRejectsUnknownOrigin),
                new Case("real-process-exit-at-revision-force", ProcessFault::verify),
                new Case("golden-v1-roundtrip-and-tail", Fixtures::check))) {
            if (filters.isEmpty() || filters.contains(test.name())) {
                test.action().run();
                passed++;
                System.out.println("PASS " + test.name());
            }
        }
        check(passed > 0, "no test matched");
        System.out.println("PASS total=" + passed);
    }

    private static void json() {
        equal("{\"a\":[9007199254740993,true,null],\"b\":1}", Json.stringify(
                Json.parse("{\"b\":1.000,\"a\":[9007199254740993,true,null]}")));
        equal("👋", Json.parse("\"\\ud83d\\udc4b\""));
        for (String bad : List.of("{\"k\":null,\"k\":2}", "[01]", "1e--2", "\"\\ud800\"")) {
            try {
                Json.parse(bad);
                throw new AssertionError("accepted invalid JSON");
            } catch (IllegalArgumentException expected) {
                check(!expected.getMessage().isBlank(), "missing parser explanation");
            }
        }
    }

    private static void layers() throws Exception {
        try (var dir = new Scratch(); var running = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(running.uri())) {
            publish(client, EAST, 0, "east-one",
                    edit(Scope.tenant(), "x", 1),
                    edit(Scope.environment("prod"), "x", 2),
                    operation(Scope.application(API), "x", "MASK"),
                    edit(Scope.tenant(), "with.null", null));
            publish(client, WEST, 0, "east-one", edit(Scope.tenant(), "x", 60));
            var app = document(client, API, null);
            equal(false, field(app, "x").get("present"));
            check(!field(app, "x").containsKey("value"), "mask must omit value");
            equal("APPLICATION", winner(app, "x"));
            equal(true, field(app, "with.null").get("present"));
            equal(null, value(app, "with.null"));
            equal(2L, Json.integer(value(document(client, WORKER, null), "x")));
            equal(60L, Json.integer(value(document(client, WEST_API, null), "x")));
            publish(client, EAST, 1, "east-two", operation(Scope.application(API), "x", "DROP"));
            equal("ENVIRONMENT", winner(document(client, API, 2L), "x"));
            equal("APPLICATION", winner(document(client, API, 1L), "x"));
            equal(2L, Json.integer(value(document(client, API, 2L), "x")));
        }
    }

    private static void graph() throws Exception {
        try (var dir = new Scratch(); var running = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(running.uri())) {
            publish(client, EAST, 0, "g",
                    edit(Scope.tenant(), "base", 9007199254740993L),
                    template(Scope.tenant(), "a", "{{base}}"),
                    template(Scope.tenant(), "b", "{{a}}:{{base}}"),
                    template(Scope.tenant(), "escaped", "\\{{base}}"));
            var doc = document(client, API, 1L);
            equal(9007199254740993L, Json.integer(value(doc, "a")));
            equal("9007199254740993:9007199254740993", value(doc, "b"));
            equal("{{base}}", value(doc, "escaped"));
            var explanation = Json.map(client.explain(API, 1L, "b").get("field"));
            var dependencies = Json.array(Json.map(explanation.get("origin")).get("dependencies"));
            equal(List.of("a", "base"), dependencies.stream().map(item -> Json.map(item).get("key")).toList());
        }
    }

    private static void candidate() throws Exception {
        try (var dir = new Scratch(); var running = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(running.uri())) {
            String bad = client.draft(EAST, 0, List.of(
                    template(Scope.tenant(), "a", "{{b}}"), template(Scope.tenant(), "b", "{{a}}"),
                    edit(Scope.application(API), "a", 7)));
            var issues = client.preview(EAST, bad);
            equal(1L, Json.integer(issues.get("invalid")));
            var item = Json.map(Json.array(issues.get("issues")).getFirst());
            equal("worker", Json.map(item.get("context")).get("app"));
            equal(List.of("a", "b", "a"), Json.map(item.get("explanation")).get("chain"));
            reject("INVALID_CANDIDATE", () -> client.publish(EAST, 0, "bad", bad));
            equal(0L, client.head(EAST));
            var good = publish(client, EAST, 0, "good", template(Scope.tenant(), "a", "{{b}}"),
                    template(Scope.tenant(), "b", "{{a}}"), edit(Scope.application(API), "a", 7),
                    edit(Scope.application(WORKER), "b", true));
            equal(1L, good.activation().revision());
            equal(7L, Json.integer(value(document(client, API, null), "b")));
            equal(true, value(document(client, WORKER, null), "a"));
            String masked = client.draft(EAST, 1, List.of(operation(Scope.application(API), "a", "MASK")));
            reject("INVALID_CANDIDATE", () -> client.publish(EAST, 1, "mask", masked));
            var issue = Json.map(Json.array(client.preview(EAST, masked).get("issues")).getFirst());
            equal("MASKED_REFERENCE", Json.map(issue.get("explanation")).get("code"));
        }
    }

    private static void publishReplay() throws Exception {
        try (var dir = new Scratch()) {
            String id;
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                id = client.draft(EAST, 0, List.of(edit(Scope.tenant(), "x", 1)));
                var first = client.publish(EAST, 0, "same", id);
                equal(false, first.replayed());
                equal(first.activation(), client.publish(EAST, 0, "same", id).activation());
                reject("REQUEST_CONFLICT", () -> client.revoke(EAST, 1, "same", 0));
            }
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(true, client.publish(EAST, 0, "same", id).replayed());
                reject("HEAD_CHANGED", () -> client.revoke(EAST, 0, "another", 0));
                equal(1, client.history(EAST, 1, 8).size());
            }
        }
    }

    private static void compete() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var a = new ConfigClient(run.uri()); var b = new ConfigClient(run.uri());
             var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            String x = a.draft(EAST, 0, List.of(edit(Scope.tenant(), "x", 1)));
            String y = b.draft(EAST, 0, List.of(edit(Scope.tenant(), "x", 2)));
            var latch = new CountDownLatch(1);
            var first = threads.submit(() -> race(a, x, "first", latch));
            var second = threads.submit(() -> race(b, y, "second", latch));
            latch.countDown();
            equal(1, (first.get(5, TimeUnit.SECONDS) ? 1 : 0) + (second.get(5, TimeUnit.SECONDS) ? 1 : 0));
            equal(1, a.history(EAST, 1, 4).size());
            equal(1L, metric(a, "revision_forces"));
        }
    }

    private static boolean race(ConfigClient client, String draft, String key, CountDownLatch latch) throws Exception {
        latch.await();
        try {
            client.publish(EAST, 0, key, draft);
            return true;
        } catch (ConfigClient.Rejected error) {
            equal("HEAD_CHANGED", error.code());
            return false;
        }
    }

    private static void revokeSource() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
            publish(client, EAST, 0, "r1", edit(Scope.environment("prod"), "x", 10));
            var first = document(client, API, null);
            publish(client, EAST, 1, "r2", edit(Scope.application(API), "x", 10));
            var second = document(client, API, null);
            equal(value(first, "x"), value(second, "x"));
            check(!first.digest().equals(second.digest()), "source difference absent from digest");
            var receipt = client.revoke(EAST, 2, "r3", 1).activation();
            equal(1L, receipt.targetRevision());
            equal(3L, receipt.revision());
            var same = client.effective(API, null, first.digest());
            equal(3L, same.revision());
            check(same.document().isEmpty(), "expected semantic conditional response");
            equal("APPLICATION", winner(document(client, API, 2L), "x"));
        }
    }

    private static void pending() throws Exception {
        try (var dir = new Scratch()) {
            var key = new SubscriberKey(EAST, "reader");
            ConfigClient.Delivery pending;
            var app = new AppliedFile(dir.root.resolve("applied.json"), key, API);
            try (var run = server(dir.root.resolve("state"), Boundary.NONE); var client = new ConfigClient(run.uri())) {
                publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
                client.register(key, API);
                pending = client.poll(key, 0).orElseThrow();
                check(app.apply(pending), "expected first app write");
                publish(client, EAST, 1, "r2", edit(Scope.tenant(), "x", 2));
                publish(client, EAST, 2, "r3", edit(Scope.tenant(), "x", 3));
            }
            try (var run = server(dir.root.resolve("state"), Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(pending.offer(), client.poll(key, 0).orElseThrow().offer());
                check(!app.apply(client.poll(key, 0).orElseThrow()), "duplicated local write");
                client.ack(key, pending.offer());
                var latest = client.poll(key, 0).orElseThrow();
                equal(3L, latest.offer().revision());
                equal(3L, Json.integer(value(latest.document(), "x")));
            }
        }
    }

    private static void ackReplay() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "r");
            client.register(key, API);
            reject("CONTEXT_CONFLICT", () -> client.register(key, WORKER));
            var old = client.poll(key, 0).orElseThrow();
            var first = client.ack(key, old.offer());
            equal(false, first.replayed());
            long writes = metric(client, "cursor_writes");
            equal(true, client.ack(key, old.offer()).replayed());
            check(client.poll(key, 0).isEmpty(), "unchanged head issued another offer");
            equal(writes, metric(client, "cursor_writes"));
            publish(client, EAST, 0, "change", edit(Scope.tenant(), "x", true));
            var next = client.poll(key, 0).orElseThrow();
            equal(old.offer().revision(), client.state(key).cursor().applied().revision());
            client.ack(key, next.offer());
            reject("STALE_OFFER", () -> client.ack(key, old.offer()));
            equal(next.offer(), client.state(key).cursor().applied());
        }
    }

    private static void waitTenant() throws Exception {
        var entering = new CountDownLatch(1);
        Boundary boundary = point -> {
            if (point == Boundary.Point.POLL_BEFORE_WAIT) entering.countDown();
        };
        try (var dir = new Scratch(); var run = server(dir.root, boundary); var observes = new ConfigClient(run.uri());
             var writer = new ConfigClient(run.uri()); var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var key = new SubscriberKey(EAST, "reader");
            observes.register(key, API);
            observes.ack(key, observes.poll(key, 0).orElseThrow().offer());
            var pending = threads.submit(() -> observes.poll(key, 300));
            check(entering.await(2, TimeUnit.SECONDS), "poll did not wait");
            publish(writer, WEST, 0, "other", edit(Scope.tenant(), "x", true));
            check(pending.get(2, TimeUnit.SECONDS).isEmpty(), "another tenant produced an offer");
            equal(0L, metric(writer, "waiters_woken"));
        }
    }

    private static void waitRace() throws Exception {
        var atBoundary = new CountDownLatch(1);
        var proceed = new CountDownLatch(1);
        Boundary boundary = point -> {
            if (point == Boundary.Point.POLL_BEFORE_WAIT) {
                atBoundary.countDown();
                try {
                    check(proceed.await(3, TimeUnit.SECONDS), "wait test barrier timed out");
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IOException(error);
                }
            }
        };
        try (var dir = new Scratch(); var run = server(dir.root, boundary); var obs = new ConfigClient(run.uri());
             var writer = new ConfigClient(run.uri()); var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var key = new SubscriberKey(EAST, "race");
            obs.register(key, API);
            obs.ack(key, obs.poll(key, 0).orElseThrow().offer());
            var pending = threads.submit(() -> obs.poll(key, 3000));
            try {
                check(atBoundary.await(2, TimeUnit.SECONDS), "did not observe exact wait boundary");
                publish(writer, EAST, 0, "change", edit(Scope.tenant(), "x", 1));
            } finally {
                proceed.countDown();
            }
            equal(1L, pending.get(2, TimeUnit.SECONDS).orElseThrow().offer().revision());
        }
    }

    private static void force() throws Exception {
        try (var dir = new Scratch()) {
            var fault = new Fault();
            String id;
            try (var run = server(dir.root, fault); var client = new ConfigClient(run.uri())) {
                id = client.draft(EAST, 0, List.of(edit(Scope.tenant(), "x", 1)));
                fault.arm(Boundary.Point.REVISION_AFTER_FORCE);
                reject("IO_FAILURE", () -> client.publish(EAST, 0, "uncertain", id));
                reject("RELEASE_FENCED", () -> client.head(EAST));
                reject("RELEASE_FENCED", client::health);
            }
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(1L, client.head(EAST));
                equal(true, client.publish(EAST, 0, "uncertain", id).replayed());
            }
        }
    }

    private static void lostSignal() throws Exception {
        try (var dir = new Scratch()) {
            var fault = new Fault();
            try (var run = server(dir.root, fault); var client = new ConfigClient(run.uri())) {
                var key = new SubscriberKey(EAST, "r");
                client.register(key, API);
                client.ack(key, client.poll(key, 0).orElseThrow().offer());
                var id = client.draft(EAST, 0, List.of(edit(Scope.tenant(), "x", true)));
                fault.arm(Boundary.Point.HEAD_BEFORE_NOTIFY);
                reject("IO_FAILURE", () -> client.publish(EAST, 0, "signal", id));
                equal(1L, client.head(EAST));
                equal(0L, metric(client, "wake_signals"));
                equal(true, client.publish(EAST, 0, "signal", id).replayed());
                equal(1L, metric(client, "wake_signals"));
                equal(1L, client.poll(key, 0).orElseThrow().offer().revision());
            }
        }
    }

    private static void offerFailure() throws Exception {
        try (var dir = new Scratch()) {
            var fault = new Fault();
            var key = new SubscriberKey(EAST, "r");
            try (var run = server(dir.root, fault); var client = new ConfigClient(run.uri())) {
                client.register(key, API);
                fault.arm(Boundary.Point.OFFER_AFTER_DURABLE);
                reject("IO_FAILURE", () -> client.poll(key, 0));
                equal(0L, client.state(key).pending().revision());
                publish(client, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            }
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                var old = client.poll(key, 0).orElseThrow().offer();
                equal(0L, old.revision());
                client.ack(key, old);
                equal(1L, client.poll(key, 0).orElseThrow().offer().revision());
            }
        }
    }

    private static void ackFailure(Boundary.Point point) throws Exception {
        try (var dir = new Scratch()) {
            var fault = new Fault();
            var key = new SubscriberKey(EAST, "r");
            configloom.observe.Offer offered;
            try (var run = server(dir.root, fault); var client = new ConfigClient(run.uri())) {
                client.register(key, API);
                offered = client.poll(key, 0).orElseThrow().offer();
                fault.arm(point);
                reject("IO_FAILURE", () -> client.ack(key, offered));
                reject("SUBSCRIPTION_FENCED", () -> client.state(key));
            }
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                boolean moved = point == Boundary.Point.ACK_AFTER_REPLACE;
                var state = client.state(key);
                equal(moved ? null : offered, state.pending());
                equal(moved ? offered : null, state.cursor() == null ? null : state.cursor().applied());
                equal(moved, client.ack(key, offered).replayed());
                equal(offered, client.state(key).cursor().applied());
            }
        }
    }

    private static void registrationFailure() throws Exception {
        try (var dir = new Scratch()) {
            var fault = new Fault();
            var key = new SubscriberKey(EAST, "registry");
            try (var run = server(dir.root, fault); var client = new ConfigClient(run.uri())) {
                fault.arm(Boundary.Point.REGISTER_AFTER_REPLACE);
                reject("IO_FAILURE", () -> client.register(key, API));
                reject("REGISTRY_FENCED", () -> client.register(key, WORKER));
            }
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(API, client.state(key).context());
                reject("CONTEXT_CONFLICT", () -> client.register(key, WORKER));
                equal(API, client.register(key, API).context());
            }
        }
    }

    private static void lock() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            io(() -> server(dir.root, Boundary.NONE));
            equal("ready", client.health().get("status"));
        }
    }

    private static void catchUpOrder() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            publish(client, EAST, 0, "seed", edit(Scope.tenant(), "x", 1));
            var key = new SubscriberKey(EAST, "reconcile");
            var bound = client.catchUp(key, API, 0);
            equal(SubscriptionMode.CATCH_UP, bound.mode());
            equal(0L, bound.origin());
            var first = client.poll(key, 0).orElseThrow();
            equal(1L, first.offer().revision());
            equal(1L, Json.integer(value(first.document(), "x")));
            client.ack(key, first.offer());

            // Change the value, then revoke back to the known revision: both are real changes.
            publish(client, EAST, 1, "raised", edit(Scope.environment("prod"), "x", 2));
            var raised = client.poll(key, 0).orElseThrow();
            equal(2L, raised.offer().revision());
            equal(2L, Json.integer(value(raised.document(), "x")));
            client.ack(key, raised.offer());
            var revoked = client.revoke(EAST, 2, "back", 1);
            equal(3L, revoked.activation().revision());
            var back = client.poll(key, 0).orElseThrow();
            equal(3L, back.offer().revision());
            equal(1L, Json.integer(value(back.document(), "x")));
            client.ack(key, back.offer());

            // Same value from a different winning source still changes the effective digest.
            publish(client, EAST, 3, "source", edit(Scope.application(API), "x", 1));
            var source = client.poll(key, 0).orElseThrow();
            equal(4L, source.offer().revision());
            equal(1L, Json.integer(value(source.document(), "x")));
            equal("APPLICATION", winner(source.document(), "x"));
            client.ack(key, source.offer());
            check(client.poll(key, 0).isEmpty(), "catch-up replayed a settled revision");
        }
    }

    private static void catchUpCursor() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "reconcile");
            client.catchUp(key, API, 0);
            // Revision 1 touches only another context; scanning it must not advance the cursor.
            publish(client, EAST, 0, "worker-only", edit(Scope.application(WORKER), "y", 9));
            check(client.poll(key, 0).isEmpty(), "unrelated context produced an offer");
            equal(null, client.state(key).cursor());
            // Revision 2 changes this context, so it is offered even though revision 1 was scanned.
            publish(client, EAST, 1, "api-change", edit(Scope.tenant(), "x", 5));
            var changed = client.poll(key, 0).orElseThrow();
            equal(2L, changed.offer().revision());
            client.ack(key, changed.offer());
            equal(2L, client.state(key).cursor().applied().revision());
            // Revision 3 again touches only the other context; the applied cursor stays at 2 even
            // across repeated idle polls that keep scanning the unchanged frontier.
            publish(client, EAST, 2, "worker-again", edit(Scope.application(WORKER), "y", 10));
            check(client.poll(key, 0).isEmpty(), "scan of unchanged revision produced an offer");
            check(client.poll(key, 0).isEmpty(), "repeated idle scan produced an offer");
            equal(2L, client.state(key).cursor().applied().revision());
        }
    }

    private static void catchUpReconnect() throws Exception {
        try (var dir = new Scratch()) {
            var key = new SubscriberKey(EAST, "reconcile");
            configloom.observe.Offer pending;
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                client.catchUp(key, API, 0);
                publish(client, EAST, 0, "one", edit(Scope.tenant(), "x", 1));
                pending = client.poll(key, 0).orElseThrow().offer();
                equal(1L, pending.revision());
                publish(client, EAST, 1, "two", edit(Scope.tenant(), "x", 2));
                publish(client, EAST, 2, "three", edit(Scope.tenant(), "x", 3));
            }
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                // The original unacknowledged offer comes back first, token and document intact.
                var replay = client.poll(key, 0).orElseThrow();
                equal(pending, replay.offer());
                equal(1L, Json.integer(value(replay.document(), "x")));
                client.ack(key, replay.offer());
                // Then the client resumes exactly after the applied revision, without skipping or repeating.
                var second = client.poll(key, 0).orElseThrow();
                equal(2L, second.offer().revision());
                equal(2L, Json.integer(value(second.document(), "x")));
                client.ack(key, second.offer());
                var third = client.poll(key, 0).orElseThrow();
                equal(3L, third.offer().revision());
                equal(3L, Json.integer(value(third.document(), "x")));
                client.ack(key, third.offer());
                check(client.poll(key, 0).isEmpty(), "catch-up repeated a settled revision");
            }
        }
    }

    private static void coalesceStillMerges() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var key = new SubscriberKey(EAST, "reader");
            // Registering without a mode keeps the original coalescing behaviour.
            var bound = client.register(key, API);
            equal(SubscriptionMode.COALESCE, bound.mode());
            equal(null, bound.origin());
            client.ack(key, client.poll(key, 0).orElseThrow().offer());
            publish(client, EAST, 0, "one", edit(Scope.tenant(), "x", 1));
            publish(client, EAST, 1, "two", edit(Scope.tenant(), "x", 2));
            publish(client, EAST, 2, "three", edit(Scope.tenant(), "x", 3));
            var merged = client.poll(key, 0).orElseThrow();
            equal(3L, merged.offer().revision());
            equal(3L, Json.integer(value(merged.document(), "x")));
            reject("MODE_CONFLICT", () -> client.catchUp(key, API, 0));
            reject("MODE_CONFLICT", () -> client.register(key, API, SubscriptionMode.CATCH_UP, 0L));
        }
    }

    private static void catchUpRejectsUnknownOrigin() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            publish(client, EAST, 0, "one", edit(Scope.tenant(), "x", 1));
            var key = new SubscriberKey(EAST, "reconcile");
            reject("UNKNOWN_REVISION", () -> client.catchUp(key, API, 9));
            reject("UNKNOWN_SUBSCRIPTION", () -> client.state(key));
            // Origins are per tenant: west's revision space is independent of east's.
            publish(client, WEST, 0, "west", edit(Scope.tenant(), "x", 1));
            var west = client.catchUp(new SubscriberKey(WEST, "west"), WEST_API, 1);
            equal(1L, west.origin());
            check(client.poll(new SubscriberKey(WEST, "west"), 0).isEmpty(), "origin revision was redelivered");
            var done = client.catchUp(key, API, 1);
            equal(SubscriptionMode.CATCH_UP, done.mode());
            equal(1L, done.origin());
            // Idempotent re-registration is allowed with an identical mode and origin.
            equal(done, client.catchUp(key, API, 1));
        }
    }

    private static void relay() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var left = LoopbackRelay.start(run.uri(), 0); var right = LoopbackRelay.start(run.uri(), 0);
             var a = new ConfigClient(left.uri()); var b = new ConfigClient(right.uri())) {
            var key = new SubscriberKey(EAST, "relay");
            a.register(key, API);
            var offered = a.poll(key, 0).orElseThrow();
            left.close();
            var replay = b.poll(key, 0).orElseThrow();
            equal(offered, replay);
            b.ack(key, replay.offer());
            check(b.poll(key, 0).isEmpty(), "zero-change poll through relay");
            var first = document(b, API, null);
            check(b.effective(API, null, first.digest()).document().isEmpty(), "conditional transport response");
        }
    }
}

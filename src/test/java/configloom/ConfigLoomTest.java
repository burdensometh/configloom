package configloom;

import configloom.catalog.Scope;
import configloom.observe.SubscriberKey;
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
                new Case("narrow-activation-isolates-contexts", ConfigLoomTest::narrow),
                new Case("narrow-mask-drop-and-tenant-gate", ConfigLoomTest::narrowMaskDrop),
                new Case("narrow-change-dependency-and-revoke", ConfigLoomTest::narrowSources),
                new Case("activation-between-empty-and-wait", ConfigLoomTest::waitRace),
                new Case("revision-force-before-reply", ConfigLoomTest::force),
                new Case("durable-head-before-signal", ConfigLoomTest::lostSignal),
                new Case("offer-write-before-reply", ConfigLoomTest::offerFailure),
                new Case("ack-before-replace", () -> ackFailure(Boundary.Point.ACK_BEFORE_REPLACE)),
                new Case("ack-after-replace", () -> ackFailure(Boundary.Point.ACK_AFTER_REPLACE)),
                new Case("registration-move-before-reply", ConfigLoomTest::registrationFailure),
                new Case("one-data-root-owner", ConfigLoomTest::lock),
                new Case("relay-replacement-keeps-offer", ConfigLoomTest::relay),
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

    private static void narrow() throws Exception {
        var entered = new CountDownLatch(2);
        Boundary boundary = point -> {
            if (point == Boundary.Point.POLL_BEFORE_WAIT) entered.countDown();
        };
        try (var dir = new Scratch(); var run = server(dir.root, boundary); var client = new ConfigClient(run.uri());
             var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            publish(client, EAST, 0, "seed", edit(Scope.tenant(), "x", 1), edit(Scope.tenant(), "y", 2));
            var affectedKey = new SubscriberKey(EAST, "api-watch");
            var unaffectedKey = new SubscriberKey(EAST, "worker-watch");
            client.register(affectedKey, API);
            client.register(unaffectedKey, WORKER);
            client.ack(affectedKey, client.poll(affectedKey, 0).orElseThrow().offer());
            client.ack(unaffectedKey, client.poll(unaffectedKey, 0).orElseThrow().offer());

            long wakesBefore = metric(client, "waiters_woken");
            long contextWakesBefore = metric(client, "context_wakes");
            long signalsBefore = metric(client, "wake_signals");
            long evalBefore = metric(client, "context_evaluations");
            var affected = threads.submit(() -> client.poll(affectedKey, 4000));
            var unaffected = threads.submit(() -> client.poll(unaffectedKey, 1500));
            check(entered.await(3, TimeUnit.SECONDS), "waiters did not reach the wait boundary");

            // A narrow application-layer edit must wake only the bound context.
            publish(client, EAST, 1, "api-only", edit(Scope.application(API), "local", 9));
            var delivery = affected.get(5, TimeUnit.SECONDS).orElseThrow();
            equal(2L, delivery.offer().revision());
            check(unaffected.get(5, TimeUnit.SECONDS).isEmpty(), "unaffected context received an offer");

            equal(1L, metric(client, "context_wakes") - contextWakesBefore);
            equal(1L, metric(client, "waiters_woken") - wakesBefore);
            equal(1L, metric(client, "wake_signals") - signalsBefore);
            // Evaluations after the pre-publish snapshot: one candidate validation per registered
            // context on the publish path, plus exactly one observation-side evaluation for the
            // affected context. The unaffected waiter timed out inside its gate and never
            // recomputed its document.
            equal((long) Support.CONTEXTS.size() + 1,
                    metric(client, "context_evaluations") - evalBefore);
            // A follow-up idle poll on the unaffected context still finds nothing, costs exactly
            // its own single empty-check evaluation and performs no durable writes.
            long writes = metric(client, "cursor_writes");
            long evalAtIdle = metric(client, "context_evaluations");
            check(client.poll(unaffectedKey, 0).isEmpty(), "unaffected context changed after the fact");
            equal(1L, metric(client, "context_evaluations") - evalAtIdle);
            equal(writes, metric(client, "cursor_writes"));
        }
    }

    private static void narrowMaskDrop() throws Exception {
        var entered = new CountDownLatch(1);
        Boundary boundary = point -> {
            if (point == Boundary.Point.POLL_BEFORE_WAIT) entered.countDown();
        };
        try (var dir = new Scratch(); var run = server(dir.root, boundary); var client = new ConfigClient(run.uri());
             var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            publish(client, EAST, 0, "seed", edit(Scope.tenant(), "x", 1), edit(Scope.tenant(), "y", 2));
            publish(client, WEST, 0, "west-seed", edit(Scope.tenant(), "x", 9));
            var apiKey = new SubscriberKey(EAST, "api-mask");
            var workerKey = new SubscriberKey(EAST, "worker-mask");
            var westKey = new SubscriberKey(WEST, "west-mask");
            client.register(apiKey, API);
            client.register(workerKey, WORKER);
            client.register(westKey, WEST_API);
            client.ack(apiKey, client.poll(apiKey, 0).orElseThrow().offer());
            client.ack(workerKey, client.poll(workerKey, 0).orElseThrow().offer());
            client.ack(westKey, client.poll(westKey, 0).orElseThrow().offer());

            // A narrow MASK on one application must reach only that context.
            long contextWakes = metric(client, "context_wakes");
            publish(client, EAST, 1, "api-mask", operation(Scope.application(API), "x", "MASK"));
            var masked = client.poll(apiKey, 0).orElseThrow();
            equal(false, field(masked.document(), "x").get("present"));
            check(client.poll(workerKey, 0).isEmpty(), "mask leaked into a sibling context");
            equal(1L, metric(client, "context_wakes") - contextWakes);
            client.ack(apiKey, masked.offer());

            // A narrow DROP on the same application is likewise isolated.
            contextWakes = metric(client, "context_wakes");
            publish(client, EAST, 2, "api-drop", operation(Scope.application(API), "x", "DROP"));
            var dropped = client.poll(apiKey, 0).orElseThrow();
            equal(1L, Json.integer(value(dropped.document(), "x")));
            check(client.poll(workerKey, 0).isEmpty(), "drop leaked into a sibling context");
            equal(1L, metric(client, "context_wakes") - contextWakes);
            client.ack(apiKey, dropped.offer());

            // Context gates are tenant-scoped: an east activation never wakes a west waiter.
            var westWait = threads.submit(() -> client.poll(westKey, 800));
            check(entered.await(3, TimeUnit.SECONDS), "west waiter did not reach the wait boundary");
            long woken = metric(client, "waiters_woken");
            publish(client, EAST, 3, "east-again", edit(Scope.application(API), "y", 5));
            check(westWait.get(3, TimeUnit.SECONDS).isEmpty(), "cross-tenant context wake observed");
            equal(woken, metric(client, "waiters_woken"));
        }
    }

    private static void narrowSources() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri());
             var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            // Tenant seed plus a template, so dependency changes can be observed through digest.
            publish(client, EAST, 0, "seed",
                    edit(Scope.tenant(), "x", 10),
                    template(Scope.tenant(), "derived", "{{x}}"));
            var apiKey = new SubscriberKey(EAST, "api-watch");
            var workerKey = new SubscriberKey(EAST, "worker-watch");
            client.register(apiKey, API);
            client.register(workerKey, WORKER);
            var first = client.poll(apiKey, 0).orElseThrow();
            client.ack(apiKey, first.offer());
            client.ack(workerKey, client.poll(workerKey, 0).orElseThrow().offer());

            // Same value from a different source: digest changes even though the scalar stays 10,
            // and the pending old offer remains replayable while a new unique offer is produced.
            publish(client, EAST, 1, "same-value", edit(Scope.application(API), "x", 10));
            var sourced = client.poll(apiKey, 0).orElseThrow();
            equal(10L, Json.integer(value(sourced.document(), "x")));
            check(!sourced.offer().digest().equals(first.offer().digest()), "same-value source swap kept the old digest");
            equal("APPLICATION", winner(sourced.document(), "x"));
            // Only API carries an application layer; worker keeps the tenant value and stays idle.
            check(client.poll(workerKey, 0).isEmpty(), "application edit leaked into another context");
            // The older, already-acknowledged offer still replays by token.
            equal(true, client.ack(apiKey, first.offer()).replayed());
            // Clear the pending offer so later activations can produce the next unique one.
            client.ack(apiKey, sourced.offer());

            // A tenant-layer dependency change reaches every context structurally; worker has no
            // application override, so its document changes, while API still wins x from its own
            // application layer and keeps an identical effective document (no offer is correct).
            long contextWakes = metric(client, "context_wakes");
            publish(client, EAST, 2, "dependency", edit(Scope.tenant(), "x", 11));
            var workerDoc = client.poll(workerKey, 0).orElseThrow();
            // A whole-item template preserves the referenced key's scalar type.
            equal(11L, Json.integer(value(workerDoc.document(), "derived")));
            equal(11L, Json.integer(value(workerDoc.document(), "x")));
            check(client.poll(apiKey, 0).isEmpty(), "overridden context was offered an unchanged document");
            // Both registered contexts were signalled for the broad tenant edit; the API waiter
            // was woken but its digest check correctly suppressed the offer.
            equal(2L, metric(client, "context_wakes") - contextWakes);

            // Touching the application layer itself changes API again, proving the context still
            // receives full documents after the no-op wake.
            publish(client, EAST, 3, "api-move", edit(Scope.application(API), "x", 12));
            var apiDoc = client.poll(apiKey, 0).orElseThrow();
            equal(12L, Json.integer(value(apiDoc.document(), "x")));
            client.ack(apiKey, apiDoc.offer());

            // Revoke republishes historical material: contexts that differ get a complete new
            // document at the new revision and a fresh offer; held offers stay replayable.
            long head = client.head(EAST);
            var held = apiDoc.offer();
            var revoked = client.revoke(EAST, head, "rollback", 1);
            equal(head + 1, revoked.activation().revision());
            var afterRevoke = client.poll(apiKey, 0).orElseThrow();
            equal(revoked.activation().revision(), afterRevoke.offer().revision());
            equal(10L, Json.integer(value(afterRevoke.document(), "x")));
            check(!afterRevoke.offer().token().equals(held.token()), "revoke reused an offer token");
            equal(true, client.ack(apiKey, held).replayed());
            // Every subscription still has at most one pending offer.
            equal(afterRevoke.offer(), client.state(apiKey).pending());
            client.ack(apiKey, afterRevoke.offer());

            // Revoking back onto material identical to the current head changes no layer, so the
            // affected set is empty: no context gate advances, yet the tenant gate still records
            // the activation and subscribers parked on long polls are repaired through it.
            long noopContextWakes = metric(client, "context_wakes");
            long signals = metric(client, "wake_signals");
            long currentHead = client.head(EAST);
            var noop = client.revoke(EAST, currentHead, "same-material", currentHead);
            equal(currentHead + 1, noop.activation().revision());
            equal(noopContextWakes, metric(client, "context_wakes"));
            equal(signals + 1, metric(client, "wake_signals"));
            check(client.poll(apiKey, 0).isEmpty(), "identical-material revoke produced an offer");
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

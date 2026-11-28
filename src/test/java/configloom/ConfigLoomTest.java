package configloom;

import configloom.catalog.Scope;
import configloom.catalog.TenantKey;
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
                new Case("contract-adjudicates-publish-and-revoke", ConfigLoomTest::contractGates),
                new Case("contract-versions-survive-restart", ConfigLoomTest::contractDurable),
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

    private static void contractGates() throws Exception {
        try (var dir = new Scratch(); var running = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(running.uri())) {
            reject("UNKNOWN_SCOPE", () -> client.registerContract(EAST,
                    List.of(rule(Scope.environment("staging"), "x", "REQUIRED", "ANY", null, null))));
            reject("UNKNOWN_TENANT", () -> client.registerContract(new TenantKey("ghost"),
                    List.of(rule(Scope.tenant(), "x", "REQUIRED", "ANY", null, null))));
            reject("BAD_REQUEST", () -> client.registerContract(EAST, List.of(
                    rule(Scope.tenant(), "x", "REQUIRED", "ANY", null, null),
                    rule(Scope.tenant(), "x", "OPTIONAL", "ANY", null, null))));
            reject("BAD_REQUEST", () -> client.registerContract(EAST,
                    List.of(rule(Scope.tenant(), "x", "REQUIRED", "STRING", 1, 2))));
            var created = client.registerContract(EAST, List.of(
                    rule(Scope.application(API), "limit", "REQUIRED", "NUMBER", 1, 100),
                    rule(Scope.tenant(), "label", "OPTIONAL", "STRING", null, null)));
            equal(false, created.get("replayed"));
            String digestV1 = Json.string(Json.map(created.get("contract")).get("digest"));
            var seeded = publish(client, EAST, 0, "c1",
                    edit(Scope.tenant(), "raw", 10),
                    template(Scope.tenant(), "limit", "{{raw}}"),
                    edit(Scope.tenant(), "label", "ok"));
            equal(1L, seeded.activation().contract().version());
            equal(digestV1, seeded.activation().contract().digest());
            // The same key now evaluates to different types per application; v1 only selects prod/api.
            publish(client, EAST, 1, "c2", edit(Scope.application(WORKER), "raw", "fast"));
            equal(10L, Json.integer(value(document(client, API, null), "limit")));
            equal("fast", value(document(client, WORKER, null), "limit"));
            // v2 widens the numeric rule to every context of the tenant.
            client.registerContract(EAST, List.of(
                    rule(Scope.application(API), "limit", "REQUIRED", "NUMBER", 1, 100),
                    rule(Scope.tenant(), "label", "OPTIONAL", "STRING", null, null),
                    rule(Scope.tenant(), "limit", "REQUIRED", "NUMBER", null, null)));
            String drift = client.draft(EAST, 2, List.of(edit(Scope.tenant(), "label", "changed")));
            var preview = client.preview(EAST, drift);
            equal(false, preview.get("valid"));
            equal(1L, Json.integer(preview.get("contractViolations")));
            equal(2L, Json.integer(Json.map(preview.get("contract")).get("version")));
            var issue = Json.map(Json.array(preview.get("issues")).getFirst());
            equal("worker", Json.map(issue.get("context")).get("app"));
            var explanation = Json.map(issue.get("explanation"));
            equal("TYPE_MISMATCH", explanation.get("code"));
            equal("limit", explanation.get("key"));
            equal("STRING", explanation.get("actual"));
            equal("NUMBER", Json.string(Json.map(explanation.get("rule")).get("type")));
            var source = Json.map(explanation.get("source"));
            equal("TENANT", Json.string(Json.map(Json.map(source.get("winner")).get("scope")).get("kind")));
            var dependencies = Json.array(source.get("dependencies"));
            equal("raw", Json.string(Json.map(dependencies.getFirst()).get("key")));
            reject("CONTRACT_VIOLATION", () -> client.publish(EAST, 2, "drift", drift));
            equal(2L, client.head(EAST));
            // Revoking to the compliant revision 1 passes and records the adjudicating contract.
            var back = client.revoke(EAST, 2, "back", 1);
            equal(3L, back.activation().revision());
            equal(2L, back.activation().contract().version());
            // Revoking to the violating revision 2 keeps the old head.
            reject("CONTRACT_VIOLATION", () -> client.revoke(EAST, 3, "bad-revoke", 2));
            equal(3L, client.head(EAST));
            // Historical reads keep the original document even though it violates the active contract.
            equal("fast", value(document(client, WORKER, 2L), "limit"));
            publish(client, EAST, 3, "fixed", edit(Scope.application(WORKER), "raw", 40));
            equal(40L, Json.integer(value(document(client, WORKER, null), "limit")));
            // v3 adds existence: prod/api must carry a numeric quota.
            client.registerContract(EAST, List.of(
                    rule(Scope.application(API), "limit", "REQUIRED", "NUMBER", 1, 100),
                    rule(Scope.application(API), "quota", "REQUIRED", "NUMBER", null, null)));
            String noQuota = client.draft(EAST, 4, List.of(edit(Scope.tenant(), "label", "v3")));
            var missing = Json.map(Json.array(client.preview(EAST, noQuota).get("issues")).getFirst());
            equal("api", Json.map(missing.get("context")).get("app"));
            var missingDetail = Json.map(missing.get("explanation"));
            equal("MISSING_KEY", missingDetail.get("code"));
            equal(null, missingDetail.get("source"));
            reject("CONTRACT_VIOLATION", () -> client.publish(EAST, 4, "no-quota", noQuota));
            equal(4L, client.head(EAST));
            publish(client, EAST, 4, "quota", edit(Scope.tenant(), "quota", 5));
            // A mask at the application layer hides the tenant value and counts as absent.
            String masked = client.draft(EAST, 5, List.of(operation(Scope.application(API), "quota", "MASK")));
            var maskIssue = Json.map(Json.array(client.preview(EAST, masked).get("issues")).getFirst());
            var maskDetail = Json.map(maskIssue.get("explanation"));
            equal("MISSING_KEY", maskDetail.get("code"));
            equal("MASK", Json.string(Json.map(Json.map(Json.map(maskDetail.get("source")))
                    .get("winner")).get("kind")));
            reject("CONTRACT_VIOLATION", () -> client.publish(EAST, 5, "mask-quota", masked));
            equal(5L, client.head(EAST));
            // Range violations report the evaluated value.
            String beyond = client.draft(EAST, 5, List.of(edit(Scope.application(API), "raw", 500)));
            var rangeIssue = Json.map(Json.array(client.preview(EAST, beyond).get("issues")).getFirst());
            var rangeDetail = Json.map(rangeIssue.get("explanation"));
            equal("OUT_OF_RANGE", rangeDetail.get("code"));
            equal(500L, Json.integer(rangeDetail.get("actual")));
            reject("CONTRACT_VIOLATION", () -> client.publish(EAST, 5, "too-big", beyond));
            equal(5L, client.head(EAST));
            // v4 forbids a key outright.
            client.registerContract(EAST, List.of(rule(Scope.tenant(), "legacy", "ABSENT", "ANY", null, null)));
            String legacy = client.draft(EAST, 5, List.of(edit(Scope.tenant(), "legacy", true)));
            var absent = Json.map(Json.array(client.preview(EAST, legacy).get("issues")).getFirst());
            equal("UNEXPECTED_KEY", Json.map(absent.get("explanation")).get("code"));
            reject("CONTRACT_VIOLATION", () -> client.publish(EAST, 5, "legacy", legacy));
            equal(5L, client.head(EAST));
            var done = publish(client, EAST, 5, "done", edit(Scope.tenant(), "label", "done"));
            equal(4L, done.activation().contract().version());
        }
    }

    private static void contractDurable() throws Exception {
        // Revision journals written before contracts existed carry no contract field.
        var legacy = configloom.release.Activation.parse(Json.object("tenant", "east", "revision", 1, "parent", 0,
                "kind", "PUBLISH", "target", null, "draft", Json.digest("d"), "material", Json.digest("m"),
                "atMs", 0));
        equal(null, legacy.contract());
        String digestV1;
        String digestV2;
        String modeDraft;
        try (var dir = new Scratch()) {
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                var first = publish(client, EAST, 0, "m1", edit(Scope.tenant(), "mode", "a"));
                equal(null, first.activation().contract());
                var created = client.registerContract(EAST,
                        List.of(rule(Scope.tenant(), "mode", "REQUIRED", "STRING", null, null)));
                digestV1 = Json.string(Json.map(created.get("contract")).get("digest"));
                var again = client.registerContract(EAST,
                        List.of(rule(Scope.tenant(), "mode", "REQUIRED", "STRING", null, null)));
                equal(true, again.get("replayed"));
                equal(digestV1, Json.string(Json.map(again.get("contract")).get("digest")));
                modeDraft = client.draft(EAST, 1, List.of(edit(Scope.tenant(), "mode", "b")));
                equal(digestV1, client.publish(EAST, 1, "m2", modeDraft).activation().contract().digest());
                var widened = client.registerContract(EAST, List.of(
                        rule(Scope.tenant(), "mode", "REQUIRED", "STRING", null, null),
                        rule(Scope.tenant(), "label", "OPTIONAL", "STRING", null, null)));
                digestV2 = Json.string(Json.map(widened.get("contract")).get("digest"));
                equal(2L, Json.integer(Json.map(widened.get("contract")).get("version")));
                equal(digestV2, publish(client, EAST, 2, "m3", edit(Scope.tenant(), "label", "x"))
                        .activation().contract().digest());
                equal(2L, metric(client, "contract_registrations"));
            }
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(digestV2, Json.string(Json.map(client.contract(EAST, null).get("contract")).get("digest")));
                equal(digestV1, Json.string(Json.map(client.contract(EAST, 1L).get("contract")).get("digest")));
                reject("UNKNOWN_CONTRACT", () -> client.contract(EAST, 3L));
                reject("CONTRACT_MISSING", () -> client.contract(WEST, null));
                // Replaying a pre-v2 publish returns the contract version actually used.
                var replayed = client.publish(EAST, 1, "m2", modeDraft);
                equal(true, replayed.replayed());
                equal(digestV1, replayed.activation().contract().digest());
                // The restored active contract still gates new commits.
                reject("CONTRACT_VIOLATION", () -> publish(client, EAST, 3, "bad-mode",
                        edit(Scope.tenant(), "mode", 7)));
                equal(3L, client.head(EAST));
                equal(1L, metric(client, "contract_violations"));
                var fourth = publish(client, EAST, 3, "m4", edit(Scope.tenant(), "mode", "c"));
                equal(digestV2, fourth.activation().contract().digest());
                var activations = client.history(EAST, 1, 8);
                equal(4, activations.size());
                equal(null, activations.get(0).contract());
                equal(digestV1, activations.get(1).contract().digest());
                equal(digestV2, activations.get(2).contract().digest());
                equal(digestV2, activations.get(3).contract().digest());
            }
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

package configloom;

import configloom.catalog.ContextCatalog;
import configloom.catalog.ContextKey;
import configloom.catalog.Definition;
import configloom.catalog.DraftPatch;
import configloom.catalog.LayerSet;
import configloom.catalog.Scope;
import configloom.catalog.TenantKey;
import configloom.observe.SubscriberKey;
import configloom.release.Impact;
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
                new Case("narrow-validation-counters", ConfigLoomTest::narrowCounters),
                new Case("narrow-validation-parity", ConfigLoomTest::narrowParity),
                new Case("narrow-impact-closure", ConfigLoomTest::impactClosure),
                new Case("narrow-invalid-keeps-head", ConfigLoomTest::narrowInvalidKeepsHead),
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

    private static String digestId(String label) {
        return Json.digest(label);
    }

    private static void narrowCounters() throws Exception {
        try (var dir = new Scratch(); var running = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(running.uri())) {
            publish(client, EAST, 0, "seed",
                    edit(Scope.tenant(), "shared", 1),
                    template(Scope.tenant(), "alias", "{{shared}}"),
                    edit(Scope.environment("prod"), "env.only", true));
            var snapshot = Map.of(
                    "candidate_contexts", metric(client, "candidate_contexts"),
                    "candidate_skipped", metric(client, "candidate_skipped"),
                    "context_evaluations", metric(client, "context_evaluations"),
                    "graph_edges", metric(client, "graph_edges"),
                    "graph_visits", metric(client, "graph_visits"));

            // An application-scope edit touches exactly one of the two registered east contexts.
            String leaf = client.draft(EAST, 1, List.of(edit(Scope.application(API), "leaf", 7)));
            var preview = client.preview(EAST, leaf);
            equal(2L, Json.integer(preview.get("contexts")));
            equal(1L, Json.integer(preview.get("evaluated")));
            equal(0L, Json.integer(preview.get("invalid")));
            client.publish(EAST, 1, "leaf-publish", leaf);
            equal(snapshot.get("candidate_contexts") + 2, metric(client, "candidate_contexts"));
            equal(snapshot.get("candidate_skipped") + 2, metric(client, "candidate_skipped"));
            equal(snapshot.get("context_evaluations") + 2, metric(client, "context_evaluations"));
            equal(2L, client.head(EAST));
            equal(7L, Json.integer(value(document(client, API, 2L), "leaf")));
            equal(true, document(client, WORKER, 2L).fields().containsKey("alias"));

            // An environment-scope edit reaches every application registered under the environment.
            long beforeContexts = metric(client, "candidate_contexts");
            publish(client, EAST, 2, "env-edit", edit(Scope.environment("prod"), "env.only", false));
            equal(beforeContexts + 2, metric(client, "candidate_contexts"));

            // A tenant-scope edit reaches every context of the tenant, but never another tenant.
            beforeContexts = metric(client, "candidate_contexts");
            publish(client, EAST, 3, "tenant-edit", edit(Scope.tenant(), "shared", 2));
            equal(beforeContexts + 2, metric(client, "candidate_contexts"));
            long westBefore = metric(client, "candidate_contexts");
            publish(client, WEST, 0, "west-edit", edit(Scope.tenant(), "shared", 3));
            equal(westBefore + 1, metric(client, "candidate_contexts"));
            equal(2L, Json.integer(value(document(client, API, null), "alias")));
            equal(3L, Json.integer(value(document(client, WEST_API, null), "shared")));

            // Replaying a committed command performs no candidate evaluation at all.
            long replayContexts = metric(client, "candidate_contexts");
            equal(true, client.publish(EAST, 3, "tenant-edit",
                    client.draft(EAST, 3, List.of(edit(Scope.tenant(), "shared", 2)))).replayed());
            equal(replayContexts, metric(client, "candidate_contexts"));

            // Revalidation after successive dependency edits follows the real closure each time,
            // and a revoke revalidates only the contexts whose winning definitions change back.
            long tracked = metric(client, "candidate_contexts");
            publish(client, EAST, 4, "dep-one", edit(Scope.application(API), "shared", 5));
            equal(tracked + 1, metric(client, "candidate_contexts"));
            publish(client, EAST, 5, "dep-two", template(Scope.application(API), "alias", "{{shared}}"));
            equal(tracked + 2, metric(client, "candidate_contexts"));
            equal("5", value(document(client, API, 6L), "alias").toString());
            tracked = metric(client, "candidate_contexts");
            client.revoke(EAST, 6, "rollback", 4);
            // Rolling back to revision 4 removes only the application-scope alias, so one closure.
            equal(tracked + 1, metric(client, "candidate_contexts"));
            equal(2L, Json.integer(value(document(client, API, 7L), "alias")));
            equal(2L, Json.integer(value(document(client, API, 7L), "shared")));
            client.revoke(EAST, 7, "rollback-again", 0);
            // Rolling back to empty material changes every context of the tenant.
            equal(2L, Json.integer(metric(client, "candidate_contexts") - tracked - 1));
            equal(true, document(client, API, 8L).fields().isEmpty());
        }
    }

    private static void narrowParity() throws Exception {
        var catalog = new ContextCatalog(CONTEXTS);
        var metrics = new Metrics();
        var resolver = new configloom.resolve.DocumentResolver(metrics, Boundary.NONE, 2 * 1024 * 1024);
        var validator = new configloom.release.ReleaseValidator(resolver, catalog, metrics);

        LayerSet seed = LayerSet.empty(EAST).edit(new configloom.catalog.DraftPatch(EAST, 0, List.of(
                new DraftPatch.Edit(Scope.tenant(), "base", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.LITERAL, 1)),
                new DraftPatch.Edit(Scope.tenant(), "a", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.TEMPLATE, "{{base}}")),
                new DraftPatch.Edit(Scope.environment("prod"), "b", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.TEMPLATE, "{{a}}"))), digestId("seed")));
        equal(true, validator.check(seed, 1).valid());

        // Masking the template winner inside one application surfaces the same indirect
        // MASKED_REFERENCE chain (b -> a) a full validation would produce.
        LayerSet masked = seed.edit(new DraftPatch(EAST, 1, List.of(
                new DraftPatch.Edit(Scope.application(API), "a", DraftPatch.Operation.MASK,
                        new Definition(Definition.Kind.MASK, null))), digestId("masked")));
        var fullMask = validator.check(masked, 2);
        var narrowMask = validator.check(seed, masked, 2);
        equal(fullMask.contexts(), narrowMask.contexts());
        equal(fullMask.invalid(), narrowMask.invalid());
        equal(fullMask.json().get("issues"), narrowMask.json().get("issues"));
        equal(1, narrowMask.evaluated());
        var maskIssue = Json.map(Json.array(narrowMask.json().get("issues")).getFirst());
        equal("MASKED_REFERENCE", Json.map(maskIssue.get("explanation")).get("code"));
        equal(List.of("b", "a"), Json.map(maskIssue.get("explanation")).get("chain"));

        // A tenant-scope template edit introducing an absent key reaches every context and
        // reports the same chain as a full validation.
        LayerSet missing = seed.edit(new DraftPatch(EAST, 1, List.of(
                new DraftPatch.Edit(Scope.tenant(), "a", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.TEMPLATE, "{{ghost}}"))), digestId("missing")));
        var fullMissing = validator.check(missing, 2);
        var narrowMissing = validator.check(seed, missing, 2);
        equal(fullMissing.json().get("issues"), narrowMissing.json().get("issues"));
        equal(2, narrowMissing.evaluated());
        equal(2, narrowMissing.invalid());
        var missingIssue = Json.map(Json.array(narrowMissing.json().get("issues")).getFirst());
        equal("MISSING_REFERENCE", Json.map(missingIssue.get("explanation")).get("code"));
        equal(List.of("a", "ghost"), Json.map(missingIssue.get("explanation")).get("chain"));

        // A DROP that removes the only environment definition affects just that layer's contexts.
        LayerSet dropped = seed.edit(new DraftPatch(EAST, 1, List.of(
                new DraftPatch.Edit(Scope.environment("prod"), "b", DraftPatch.Operation.DROP, null)),
                digestId("dropped")));
        equal(true, validator.check(seed, dropped, 2).valid());
        equal(2, validator.check(seed, dropped, 2).evaluated());

        // A no-op rewrite changes no winning definition, so no context needs re-evaluation.
        LayerSet unchanged = seed.edit(new DraftPatch(EAST, 1, List.of(
                new DraftPatch.Edit(Scope.tenant(), "base", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.LITERAL, 1))), digestId("unchanged")));
        var noop = validator.check(seed, unchanged, 2);
        equal(0, noop.evaluated());
        equal(true, noop.valid());
    }

    private static void impactClosure() throws Exception {
        var catalog = new ContextCatalog(CONTEXTS);
        LayerSet empty = LayerSet.empty(EAST);
        LayerSet tenantKey = empty.edit(new DraftPatch(EAST, 0, List.of(
                new DraftPatch.Edit(Scope.tenant(), "k", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.LITERAL, 1))), digestId("t1")));
        equal(List.of(API, WORKER), Impact.affected(catalog, empty, tenantKey));

        LayerSet appKey = tenantKey.edit(new DraftPatch(EAST, 1, List.of(
                new DraftPatch.Edit(Scope.application(API), "k", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.LITERAL, 2))), digestId("t2")));
        equal(List.of(API), Impact.affected(catalog, tenantKey, appKey));

        LayerSet envKey = appKey.edit(new DraftPatch(EAST, 2, List.of(
                new DraftPatch.Edit(Scope.environment("prod"), "k", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.LITERAL, 3))), digestId("t3")));
        equal(List.of(API, WORKER), Impact.affected(catalog, appKey, envKey));

        LayerSet dropped = envKey.edit(new DraftPatch(EAST, 3, List.of(
                new DraftPatch.Edit(Scope.application(API), "k", DraftPatch.Operation.DROP, null)),
                digestId("t4")));
        equal(List.of(API), Impact.affected(catalog, envKey, dropped));

        // A definition with identical content and digest is not a material change.
        LayerSet rewritten = dropped.edit(new DraftPatch(EAST, 4, List.of(
                new DraftPatch.Edit(Scope.tenant(), "k", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.LITERAL, 1))), digestId("t5")));
        equal(List.of(), Impact.affected(catalog, dropped, rewritten));

        // Changes stay inside their tenant boundary.
        LayerSet west = LayerSet.empty(WEST).edit(new DraftPatch(WEST, 0, List.of(
                new DraftPatch.Edit(Scope.tenant(), "k", DraftPatch.Operation.SET,
                        new Definition(Definition.Kind.LITERAL, 9))), digestId("w1")));
        equal(List.of(WEST_API), Impact.affected(catalog, LayerSet.empty(WEST), west));
    }

    private static void narrowInvalidKeepsHead() throws Exception {
        try (var dir = new Scratch(); var running = server(dir.root, Boundary.NONE);
             var client = new ConfigClient(running.uri())) {
            publish(client, EAST, 0, "seed",
                    edit(Scope.tenant(), "base", 1),
                    template(Scope.tenant(), "alias", "{{base}}"));
            equal(1L, client.head(EAST));
            long checked = metric(client, "candidate_contexts");

            // A narrow application edit that masks the template dependency is rejected, and the
            // narrow validation surfaces exactly the affected closure's MASKED_REFERENCE.
            String bad = client.draft(EAST, 1, List.of(
                    operation(Scope.application(API), "base", "MASK")));
            var preview = client.preview(EAST, bad);
            equal(2L, Json.integer(preview.get("contexts")));
            equal(1L, Json.integer(preview.get("evaluated")));
            equal(1L, Json.integer(preview.get("invalid")));
            var issue = Json.map(Json.array(preview.get("issues")).getFirst());
            equal("api", Json.map(issue.get("context")).get("app"));
            equal("MASKED_REFERENCE", Json.map(issue.get("explanation")).get("code"));
            reject("INVALID_CANDIDATE", () -> client.publish(EAST, 1, "bad-mask", bad));
            equal(1L, client.head(EAST));
            // The failed publish still only evaluated the single affected closure.
            equal(checked + 2, metric(client, "candidate_contexts"));

            // The untouched worker context and the old api document remain readable at the old head.
            equal(1L, Json.integer(value(document(client, WORKER, 1L), "alias")));
            equal(1L, Json.integer(value(document(client, API, 1L), "alias")));

            // Undoing the faulty plan with a valid narrow edit publishes against the unchanged head.
            publish(client, EAST, 1, "repair", edit(Scope.application(API), "base", 8));
            equal(2L, client.head(EAST));
            equal(8L, Json.integer(value(document(client, API, null), "alias")));
            equal(1L, Json.integer(value(document(client, WORKER, null), "alias")));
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

package configloom;

import configloom.catalog.ContextKey;
import configloom.catalog.Scope;
import configloom.catalog.TenantKey;
import configloom.observe.SubscriberKey;
import configloom.transport.ConfigClient;
import configloom.transport.ConfigHttpServer;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static configloom.Support.*;

public final class HotPathBench {
    private HotPathBench() {}

    public static void main(String[] args) throws Exception {
        int contexts = args.length > 0 ? Integer.parseInt(args[0]) : 500;
        int subscribers = args.length > 1 ? Integer.parseInt(args[1]) : 1000;
        if (contexts < 16 || contexts > 1000 || subscribers < 32 || subscribers > 5000) {
            throw new IllegalArgumentException("bench ranges: contexts 16..1000; subscriptions 32..5000");
        }
        wide(contexts);
        observe(subscribers);
        multiTenant();
        System.out.println("BENCH PASS");
    }

    private static void wide(int count) throws Exception {
        var contexts = new ArrayList<ContextKey>();
        for (int i = 0; i < count; i++) contexts.add(new ContextKey(EAST, "prod", "app" + i));
        try (var dir = new Scratch();
             var run = ConfigHttpServer.start(settings(dir.root, contexts), TIME, Boundary.NONE);
             var client = new ConfigClient(run.uri())) {
            var edits = new ArrayList<>();
            for (int i = 0; i < 50; i++) edits.add(edit(Scope.tenant(), "shared." + i, i));
            edits.add(template(Scope.tenant(), "alias", "{{shared.17}}"));
            var seed = client.draft(EAST, 0, edits);
            client.publish(EAST, 0, "wide", seed);
            var times = new ArrayList<Long>();
            for (ContextKey context : contexts) {
                long start = System.nanoTime();
                var doc = document(client, context, 1L);
                equal(17L, Json.integer(value(doc, "alias")));
                times.add(System.nanoTime() - start);
            }
            report("sibling-context-get", times);
            long checked = metric(client, "candidate_contexts");
            long skipped = metric(client, "candidate_skipped");
            long evaluations = metric(client, "context_evaluations");
            long nodes = metric(client, "overlay_definitions");
            long edges = metric(client, "graph_edges");
            long visits = metric(client, "graph_visits");
            long t = System.nanoTime();
            publish(client, EAST, 1, "single-leaf", edit(Scope.application(contexts.getLast()), "shared.17", 99));
            long elapsed = System.nanoTime() - t;
            // A narrow application-scope edit revalidates only the one affected context closure,
            // regardless of how many sibling applications are registered for the tenant.
            equal(1L, metric(client, "candidate_contexts") - checked);
            equal((long) count - 1, metric(client, "candidate_skipped") - skipped);
            equal(1L, metric(client, "context_evaluations") - evaluations);
            System.out.printf("publish-single-leaf contexts=%d evaluated=1 skipped=%d definitions=%d edges=%d visits=%d elapsed_ms=%.2f%n",
                    count, count - 1, metric(client, "overlay_definitions") - nodes,
                    metric(client, "graph_edges") - edges, metric(client, "graph_visits") - visits,
                    elapsed / 1_000_000d);
            equal(99L, Json.integer(value(document(client, contexts.getLast(), 2L), "alias")));
            equal(17L, Json.integer(value(document(client, contexts.getFirst(), 2L), "alias")));
        }
    }

    private static void observe(int count) throws Exception {
        int waiters = 16;
        var entered = new CountDownLatch(waiters);
        Boundary boundary = point -> {
            if (point == Boundary.Point.POLL_BEFORE_WAIT) entered.countDown();
        };
        try (var dir = new Scratch(); var run = server(dir.root, boundary); var client = new ConfigClient(run.uri());
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var keys = new ArrayList<SubscriberKey>(count);
            for (int i = 0; i < count; i++) {
                var key = new SubscriberKey(EAST, "s" + i);
                keys.add(key);
            }
            int lanes = 12;
            var warmup = new ArrayList<java.util.concurrent.Future<?>>();
            for (int lane = 0; lane < lanes; lane++) {
                int start = lane;
                warmup.add(workers.submit(() -> {
                    for (int i = start; i < keys.size(); i += lanes) {
                        var key = keys.get(i);
                        client.register(key, API);
                        client.ack(key, client.poll(key, 0).orElseThrow().offer());
                    }
                    return null;
                }));
            }
            for (var result : warmup) result.get(90, TimeUnit.SECONDS);
            long writes = metric(client, "cursor_writes");
            var times = new ArrayList<Long>();
            for (var key : keys) {
                long t = System.nanoTime();
                check(client.poll(key, 0).isEmpty(), "unexpected offer on idle subscription");
                times.add(System.nanoTime() - t);
            }
            equal(writes, metric(client, "cursor_writes"));
            report("idle-observer-poll", times);
            var waiting = new ArrayList<java.util.concurrent.Future<Long>>();
            for (var key : keys.subList(0, waiters)) {
                waiting.add(workers.submit(() -> {
                    long start = System.nanoTime();
                    equal(1L, client.poll(key, 4000).orElseThrow().offer().revision());
                    return System.nanoTime() - start;
                }));
            }
            check(entered.await(3, TimeUnit.SECONDS), "waiting clients were not ready");
            publish(client, WEST, 0, "unrelated", edit(Scope.tenant(), "x", 1));
            equal(0L, metric(client, "waiters_woken"));
            publish(client, EAST, 0, "affected", edit(Scope.tenant(), "x", 2));
            times.clear();
            for (var result : waiting) times.add(result.get(5, TimeUnit.SECONDS));
            equal(writes + waiters, metric(client, "cursor_writes"));
            report("affected-waits", times);
            System.out.printf("observation subscriptions=%d idle_physical_writes=0 changed_offer_writes=%d wake_count=%d%n",
                    count, waiters, metric(client, "waiters_woken"));
        }
    }

    private static void multiTenant() throws Exception {
        int tenants = 8;
        int rounds = 8;
        var contexts = new ArrayList<ContextKey>();
        for (int i = 0; i < tenants; i++) contexts.add(new ContextKey(new TenantKey("tenant" + i), "prod", "api"));
        try (var dir = new Scratch();
             var run = ConfigHttpServer.start(settings(dir.root, contexts), TIME, Boundary.NONE);
             var client = new ConfigClient(run.uri()); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();
            var active = new ArrayList<java.util.concurrent.Future<Long>>();
            for (var key : contexts) {
                active.add(workers.submit(() -> {
                    for (int i = 0; i < rounds; i++) {
                        equal((long) i + 1, publish(client, key.tenant(), i, "r" + i,
                                edit(Scope.tenant(), "index", i)).activation().revision());
                    }
                    return client.head(key.tenant());
                }));
            }
            for (var task : active) equal((long) rounds, task.get(10, TimeUnit.SECONDS));
            long forces = metric(client, "revision_forces");
            equal((long) tenants * rounds, forces);
            System.out.printf("multitenant-activation tenants=%d commits=%d forces=%d elapsed_ms=%.2f%n",
                    tenants, tenants * rounds, forces, (System.nanoTime() - start) / 1_000_000d);
        }
    }

    private static void report(String name, List<Long> values) {
        var ordered = values.stream().sorted().toList();
        System.out.printf("%s samples=%d p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f%n", name, ordered.size(),
                at(ordered, 0.5), at(ordered, 0.95), at(ordered, 0.99));
    }

    private static double at(List<Long> ordered, double percentile) {
        return ordered.get((int) Math.ceil(ordered.size() * percentile) - 1) / 1_000_000d;
    }
}

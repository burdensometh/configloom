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
            long nodes = metric(client, "overlay_definitions");
            long edges = metric(client, "graph_edges");
            long t = System.nanoTime();
            publish(client, EAST, 1, "single-leaf", edit(Scope.application(contexts.getLast()), "shared.17", 99));
            long elapsed = System.nanoTime() - t;
            equal((long) count, metric(client, "candidate_contexts") - checked);
            System.out.printf("publish-single-leaf contexts=%d definitions=%d edges=%d elapsed_ms=%.2f%n",
                    count, metric(client, "overlay_definitions") - nodes, metric(client, "graph_edges") - edges,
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
        // The same concurrent workload against the legacy one-force-per-activation journal and against
        // the grouped journal, so the reported counts are directly comparable.
        Run solo = concurrentPublishes(contexts, rounds, true);
        Run grouped = concurrentPublishes(contexts, rounds, false);
        long commits = (long) tenants * rounds;
        equal(commits, grouped.activations());
        equal(commits, solo.activations());
        equal(commits, solo.forces());
        check(grouped.forces() < solo.forces(), "group commit did not reduce forced syncs");
        check(grouped.synced(), "grouped journal did not report its records durable");
        System.out.printf("multitenant-activation tenants=%d commits=%d "
                        + "solo_forces=%d solo_p50_ms=%.3f solo_p99_ms=%.3f "
                        + "grouped_forces=%d grouped_batches=%d grouped_p50_ms=%.3f grouped_p99_ms=%.3f "
                        + "elapsed_solo_ms=%.2f elapsed_grouped_ms=%.2f%n",
                tenants, commits,
                solo.forces(), solo.latency(0.5), solo.latency(0.99),
                grouped.forces(), grouped.batches(), grouped.latency(0.5), grouped.latency(0.99),
                solo.elapsedMs(), grouped.elapsedMs());
    }

    private record Run(long activations, long forces, long batches, long records, List<Long> times, long elapsedNanos) {
        boolean synced() {
            return records == activations && activations > 0;
        }

        double latency(double percentile) {
            var ordered = times.stream().sorted().toList();
            return at(ordered, percentile);
        }

        double elapsedMs() {
            return elapsedNanos / 1_000_000d;
        }
    }

    private static Run concurrentPublishes(List<ContextKey> contexts, int rounds, boolean legacy) throws Exception {
        try (var dir = new Scratch();
             var run = ConfigHttpServer.start(settings(dir.root, contexts, !legacy), TIME, Boundary.NONE);
             var client = new ConfigClient(run.uri()); var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime();
            var active = new ArrayList<java.util.concurrent.Future<List<Long>>>();
            for (var key : contexts) {
                active.add(workers.submit(() -> {
                    var times = new ArrayList<Long>();
                    for (int i = 0; i < rounds; i++) {
                        long t = System.nanoTime();
                        equal((long) i + 1, publish(client, key.tenant(), i, "r" + i,
                                edit(Scope.tenant(), "index", i)).activation().revision());
                        times.add(System.nanoTime() - t);
                    }
                    return times;
                }));
            }
            var times = new ArrayList<Long>();
            for (var task : active) times.addAll(task.get(30, TimeUnit.SECONDS));
            long elapsed = System.nanoTime() - start;
            for (var key : contexts) equal((long) rounds, client.head(key.tenant()));
            return new Run(metric(client, "activations"), metric(client, "revision_forces"),
                    metric(client, "commit_batches"), metric(client, "revision_records"), times, elapsed);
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

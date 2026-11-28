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
        narrowObserve();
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

    private static void narrowObserve() throws Exception {
        int total = 48;
        int waiters = 24;
        var contexts = new ArrayList<ContextKey>();
        for (int i = 0; i < total; i++) contexts.add(new ContextKey(EAST, "prod", "svc" + i));
        var entered = new CountDownLatch(waiters);
        Boundary boundary = point -> {
            if (point == Boundary.Point.POLL_BEFORE_WAIT) entered.countDown();
        };
        try (var dir = new Scratch();
             var run = ConfigHttpServer.start(settings(dir.root, contexts), TIME, boundary);
             var client = new ConfigClient(run.uri());
             var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            publish(client, EAST, 0, "narrow-seed",
                    edit(Scope.tenant(), "shared", 1),
                    template(Scope.tenant(), "shared.text", "v={{shared}}"));
            var keys = new ArrayList<SubscriberKey>(total);
            for (var context : contexts) keys.add(new SubscriberKey(EAST, "watch-" + context.application()));
            int lanes = 12;
            var warmup = new ArrayList<java.util.concurrent.Future<?>>();
            for (int lane = 0; lane < lanes; lane++) {
                int start = lane;
                warmup.add(workers.submit(() -> {
                    for (int i = start; i < keys.size(); i += lanes) {
                        var context = contexts.get(i);
                        var key = keys.get(i);
                        client.register(key, context);
                        client.ack(key, client.poll(key, 0).orElseThrow().offer());
                    }
                    return null;
                }));
            }
            for (var result : warmup) result.get(90, TimeUnit.SECONDS);

            // Half the fleet parks on long polls; the other half stays idle.
            var waiting = new ArrayList<java.util.concurrent.Future<java.util.Optional<Long>>>();
            for (int i = 0; i < waiters; i++) {
                var key = keys.get(i);
                waiting.add(workers.submit(() -> client.poll(key, 4000).map(delivery -> delivery.offer().revision())));
            }
            check(entered.await(5, TimeUnit.SECONDS), "narrow waiters were not ready");

            ContextKey target = contexts.get(7);
            long wokenBefore = metric(client, "waiters_woken");
            long contextWakesBefore = metric(client, "context_wakes");
            long signalsBefore = metric(client, "wake_signals");
            long evalBeforePublish = metric(client, "context_evaluations");
            publish(client, EAST, 1, "one-application", edit(Scope.application(target), "leaf", 42));

            // The single parked waiter on the changed context gets the new revision. The other
            // parked waiters are not signalled and only re-check once when their poll times out.
            int delivered = 0;
            for (int i = 0; i < waiting.size(); i++) {
                var outcome = waiting.get(i).get(6, TimeUnit.SECONDS);
                if (i == 7) {
                    equal(2L, outcome.orElseThrow());
                    delivered++;
                } else {
                    check(outcome.isEmpty(), "narrow change woke an unaffected waiter at index " + i);
                }
            }
            equal(1, delivered);
            equal(1L, metric(client, "context_wakes") - contextWakesBefore);
            equal(1L, metric(client, "waiters_woken") - wokenBefore);
            equal(1L, metric(client, "wake_signals") - signalsBefore);
            // Evaluation accounting across the activation:
            //  - publish path: one candidate validation per registered context (total),
            //  - observation path: one evaluation for the affected waiter, plus one empty-check
            //    per unaffected waiter when its long poll times out (waiters - 1).
            // No unaffected context was recomputed in response to the change itself.
            equal((long) total + waiters,
                    metric(client, "context_evaluations") - evalBeforePublish);

            // Idle subscriptions that never parked stay empty; each costs exactly its own single
            // empty-check evaluation and performs no durable writes.
            long writes = metric(client, "cursor_writes");
            long evalAtIdle = metric(client, "context_evaluations");
            for (int i = waiters; i < total; i++) {
                check(client.poll(keys.get(i), 0).isEmpty(), "idle subscription on untouched context got an offer");
            }
            equal((long) (total - waiters), metric(client, "context_evaluations") - evalAtIdle);
            equal(writes, metric(client, "cursor_writes"));

            // A broad environment-layer edit fans out to every context in the environment.
            long broadBefore = metric(client, "context_wakes");
            publish(client, EAST, 2, "whole-environment", edit(Scope.environment("prod"), "shared", 2));
            equal((long) total, metric(client, "context_wakes") - broadBefore);
            System.out.printf("narrow-observe contexts=%d parked=%d affected_wakes=1 unaffected_wakes=0 "
                            + "affected_evaluations=1 unaffected_evaluations=0 narrow_context_wakes=%d "
                            + "environment_context_wakes=%d%n",
                    total, waiters, 1L, metric(client, "context_wakes") - broadBefore);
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

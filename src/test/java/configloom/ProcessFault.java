package configloom;

import configloom.catalog.Scope;
import configloom.transport.ConfigClient;
import configloom.transport.ConfigHttpServer;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static configloom.Support.*;

public final class ProcessFault {
    private ProcessFault() {}

    public static void main(String[] args) throws Exception {
        var point = Boundary.Point.valueOf(args[1]);
        Path marker = Path.of(args[2]);
        Boundary blocking = observed -> {
            if (observed != point) return;
            Files.writeString(marker, point.name(), StandardCharsets.UTF_8);
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IOException(error);
            }
        };
        try (var child = ConfigHttpServer.start(settings(Path.of(args[0])), TIME, blocking)) {
            System.out.println(child.uri());
            System.out.flush();
            new CountDownLatch(1).await();
        }
    }

    static void verify() throws Exception {
        cut(Boundary.Point.REVISION_BEFORE_FORCE, false);
        cut(Boundary.Point.REVISION_AFTER_FORCE, true);
    }

    static void cutUpgrade() throws Exception {
        cutUpgradeAt(Boundary.Point.UPGRADE_BEFORE_COMMIT);
        cutUpgradeAt(Boundary.Point.UPGRADE_AFTER_COMMIT);
    }

    private static void cutUpgradeAt(Boundary.Point point) throws Exception {
        try (var scratch = new Scratch()) {
            Path state = scratch.root.resolve("state");
            Path hit = scratch.root.resolve("boundary");
            try (var run = server(state, Boundary.NONE, configloom.store.StoreLayout.V1);
                 var client = new ConfigClient(run.uri())) {
                publish(client, EAST, 0, "one", edit(Scope.tenant(), "x", 1));
                publish(client, EAST, 1, "two", edit(Scope.application(API), "z", 7));
            }
            var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("java.class.path"), ProcessFault.class.getName(),
                    state.toString(), point.name(), hit.toString())
                    .redirectError(scratch.root.resolve("child-stderr.log").toFile())
                    .redirectOutput(scratch.root.resolve("child-stdout.log").toFile()).start();
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!Files.exists(hit) && process.isAlive() && System.nanoTime() < deadline) Thread.sleep(10);
                equal(point.name(), Files.readString(hit));
                check(process.isAlive(), "child exited before the upgrade boundary hold");
            } finally {
                process.destroyForcibly();
                check(process.waitFor(5, TimeUnit.SECONDS), "child did not terminate");
            }
            try (var run = server(state, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(2L, client.head(EAST));
                check(Files.exists(state.resolve("storage.v2")), "upgrade did not commit after process cut");
                check(!Files.exists(state.resolve("revisions.v1.log")), "v1 journal survived completed upgrade");
                String again = client.draft(EAST, 0, List.of(edit(Scope.tenant(), "x", 1)));
                equal(true, client.publish(EAST, 0, "one", again).replayed());
                equal(3L, publish(client, EAST, 2, "three", edit(Scope.tenant(), "x", 3)).activation().revision());
                equal(7L, Json.integer(value(document(client, API, 2L), "z")));
                equal(3L, Json.integer(value(document(client, API, null), "x")));
                System.out.printf("process-cut point=%s exit=%d upgrade_recovered_head=%d%n",
                        point, process.exitValue(), client.head(EAST));
            }
        }
    }

    private static void cut(Boundary.Point point, boolean committed) throws Exception {
        try (var scratch = new Scratch(); var background = Executors.newVirtualThreadPerTaskExecutor()) {
            Path state = scratch.root.resolve("state");
            Path hit = scratch.root.resolve("boundary");
            var process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", System.getProperty("java.class.path"), ProcessFault.class.getName(),
                    state.toString(), point.name(), hit.toString())
                    .redirectError(scratch.root.resolve("child-stderr.log").toFile()).start();
            String id;
            try (var pipe = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String origin = background.submit(pipe::readLine).get(10, TimeUnit.SECONDS);
                try (var client = new ConfigClient(URI.create(origin))) {
                    id = client.draft(EAST, 0, List.of(edit(Scope.tenant(), "x", 123)));
                    var sending = background.submit(() -> {
                        try {
                            client.publish(EAST, 0, "process", id);
                            return false;
                        } catch (IOException expected) {
                            return true;
                        }
                    });
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
                    while (!Files.exists(hit) && process.isAlive() && System.nanoTime() < deadline) Thread.sleep(10);
                    try {
                        equal(point.name(), Files.readString(hit));
                    } finally {
                        process.destroyForcibly();
                        check(process.waitFor(5, TimeUnit.SECONDS), "child did not terminate");
                    }
                    check(sending.get(5, TimeUnit.SECONDS), "child returned a successful receipt");
                }
            } finally {
                if (process.isAlive()) process.destroyForcibly();
            }
            try (var run = server(state, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                long head = client.head(EAST);
                if (committed) equal(1L, head);
                else check(head == 0 || head == 1, "unconfirmed publish produced invalid head");
                if (head == 0) equal(id, client.draft(EAST, 0, List.of(edit(Scope.tenant(), "x", 123))));
                equal(head == 1, client.publish(EAST, 0, "process", id).replayed());
                equal(1L, client.head(EAST));
                equal(123L, Json.integer(value(document(client, API, null), "x")));
                System.out.printf("process-cut point=%s exit=%d recovered_head=%d%n", point, process.exitValue(), head);
            }
        }
    }
}

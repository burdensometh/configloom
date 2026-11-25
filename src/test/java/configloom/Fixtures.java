package configloom;

import configloom.catalog.Scope;
import configloom.observe.SubscriberKey;
import configloom.transport.ConfigClient;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;

import static configloom.Support.*;

public final class Fixtures {
    private static final String JOURNAL = "revisions.v1.log";
    private static final Path DISTRIBUTED = Path.of("samples/v1");
    private static final SubscriberKey CONFIRMED = new SubscriberKey(EAST, "applied");
    private static final SubscriberKey PENDING = new SubscriberKey(EAST, "pending");

    private Fixtures() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("pass a new fixture directory");
        write(Path.of(args[0]));
    }

    static void write(Path out) throws Exception {
        Files.createDirectory(out);
        try (var dir = new Scratch()) {
            Path state = dir.root.resolve("store");
            int cleanBytes;
            try (var run = server(state, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                base(client);
                var before = client.poll(PENDING, 0).orElseThrow();
                equal(2L, before.offer().revision());
                var revoke = client.revoke(EAST, 2, "rollback", 1);
                equal(3L, revoke.activation().revision());
                var request = HttpRequest.newBuilder(
                        run.uri().resolve("/v1/tenants/east/effective?env=prod&app=api&revision=3")).GET().build();
                try (var http = HttpClient.newHttpClient()) {
                    var response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
                    equal(200, response.statusCode());
                    Files.writeString(out.resolve("effective-request.txt"), "GET " + request.uri().getRawPath()
                            + "?" + request.uri().getRawQuery() + "\n");
                    Files.write(out.resolve("effective-response.json"), response.body());
                    Files.writeString(out.resolve("effective-etag.txt"), response.headers().firstValue("ETag")
                            .orElseThrow() + "\n");
                }
                copyStore(state, out.resolve("normal"));
                cleanBytes = Math.toIntExact(Files.size(state.resolve(JOURNAL)));
                publish(client, EAST, 3, "tail", edit(Scope.application(API), "shadow", true));
            }
            Path interrupted = out.resolve("interrupted");
            copyStore(out.resolve("normal"), interrupted);
            byte[] complete = Files.readAllBytes(state.resolve(JOURNAL));
            byte[] torn = Arrays.copyOfRange(complete, cleanBytes, complete.length - 3);
            Files.write(interrupted.resolve(JOURNAL), torn, StandardOpenOption.APPEND);
            Path records = interrupted.resolve("subscriptions/east");
            Files.copy(records.resolve("pending.cursor"), records.resolve(".pending-v1.tmp"));
        }
        System.out.println("generated v1 " + out);
    }

    private static void base(ConfigClient client) throws Exception {
        publish(client, EAST, 0, "east-initial",
                edit(Scope.tenant(), "timeout", 10),
                edit(Scope.environment("prod"), "timeout", 20),
                template(Scope.tenant(), "shown", "{{timeout}}"),
                edit(Scope.tenant(), "preview.only", true),
                operation(Scope.application(API), "preview.only", "MASK"));
        publish(client, WEST, 0, "east-initial", edit(Scope.tenant(), "timeout", 40));
        client.register(CONFIRMED, API);
        client.register(PENDING, API);
        client.ack(CONFIRMED, client.poll(CONFIRMED, 0).orElseThrow().offer());
        publish(client, EAST, 1, "second", edit(Scope.application(API), "timeout", 20));
    }

    private static void copyStore(Path source, Path target) throws Exception {
        try (var files = Files.walk(source)) {
            for (Path path : files.sorted().toList()) {
                if (path.getFileName().toString().equals("broker.lock")) continue;
                Path destination = target.resolve(source.relativize(path));
                if (Files.isDirectory(path)) Files.createDirectory(destination);
                else Files.copy(path, destination);
            }
        }
    }

    static void check() throws Exception {
        try (var dir = new Scratch()) {
            var local = dir.root.resolve("regenerated");
            write(local);
            try (var files = Files.walk(local)) {
                for (Path path : files.filter(Files::isRegularFile).toList()) {
                    equal(-1L, Files.mismatch(path, DISTRIBUTED.resolve(local.relativize(path))));
                }
            }
            var existing = dir.root.resolve("imported");
            copyStore(DISTRIBUTED.resolve("interrupted"), existing);
            try (var run = server(existing, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(3L, client.head(EAST));
                equal(-1L, Files.mismatch(existing.resolve(JOURNAL), DISTRIBUTED.resolve("normal").resolve(JOURNAL)));
                equal(1L, client.head(WEST));
                equal(1L, client.state(CONFIRMED).cursor().applied().revision());
                var cached = client.poll(PENDING, 0).orElseThrow();
                equal(2L, cached.offer().revision());
                equal("APPLICATION", winner(cached.document(), "timeout"));
                client.ack(PENDING, cached.offer());
                var next = client.poll(PENDING, 0).orElseThrow();
                equal(3L, next.offer().revision());
                equal("ENVIRONMENT", winner(next.document(), "timeout"));
                client.ack(PENDING, next.offer());
                equal(4L, publish(client, EAST, 3, "new-on-v1", edit(Scope.tenant(), "new", true)).activation().revision());
            }
            var damaged = dir.root.resolve("corrupt");
            copyStore(DISTRIBUTED.resolve("normal"), damaged);
            Path journal = damaged.resolve(JOURNAL);
            byte[] all = Files.readAllBytes(journal);
            all[all.length - 1] ^= 1;
            Files.write(journal, all);
            io(() -> server(damaged, Boundary.NONE));
            equal(all.length, (int) Files.size(journal));
        }
    }
}

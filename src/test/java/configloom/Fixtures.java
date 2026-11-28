package configloom;

import configloom.catalog.Scope;
import configloom.observe.SubscriberKey;
import configloom.release.StorageAudit;
import configloom.store.StoreLayout;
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
            try (var run = server(state, Boundary.NONE, StoreLayout.V1); var client = new ConfigClient(run.uri())) {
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

    static void verify() throws Exception {
        try (var dir = new Scratch()) {
            var local = dir.root.resolve("regenerated");
            write(local);
            try (var files = Files.walk(local)) {
                for (Path path : files.filter(Files::isRegularFile).toList()) {
                    equal(-1L, Files.mismatch(path, DISTRIBUTED.resolve(local.relativize(path))));
                }
            }
            upgradeInterrupted(dir.root.resolve("imported"));
            continueLegacy(dir.root.resolve("legacy"));
            corruptRefusesUpgrade(dir.root.resolve("corrupt"));
        }
    }

    /** A real v1 directory upgrades on open; old identities resolve and writing continues on v2. */
    private static void upgradeInterrupted(Path existing) throws Exception {
        copyStore(DISTRIBUTED.resolve("interrupted"), existing);
        try (var run = server(existing, Boundary.NONE); var client = new ConfigClient(run.uri())) {
            equal(3L, client.head(EAST));
            equal(1L, client.head(WEST));
            check(Files.exists(existing.resolve("storage.v2")), "v2 marker missing after upgrade");
            check(!Files.exists(existing.resolve("storage.v1")), "v1 marker survived upgrade");
            check(!Files.exists(existing.resolve(JOURNAL)), "v1 journal survived upgrade");
            check(Files.isRegularFile(existing.resolve("layers.v2.log")), "layer log missing after upgrade");
            check(Files.isRegularFile(existing.resolve("revisions.v2.log")), "v2 journal missing after upgrade");

            var golden = client.effective(API, 3L, null);
            equal(Files.readString(DISTRIBUTED.resolve("effective-etag.txt")).strip(), "\"" + golden.digest() + "\"");
            byte[] body = Json.bytes(golden.document().orElseThrow().json());
            check(Arrays.equals(Files.readAllBytes(DISTRIBUTED.resolve("effective-response.json")), body),
                    "upgraded revision 3 document differs from golden v1 response");

            String replay = client.draft(EAST, 0, List.of(
                    edit(Scope.tenant(), "timeout", 10),
                    edit(Scope.environment("prod"), "timeout", 20),
                    template(Scope.tenant(), "shown", "{{timeout}}"),
                    edit(Scope.tenant(), "preview.only", true),
                    operation(Scope.application(API), "preview.only", "MASK")));
            var repeated = client.publish(EAST, 0, "east-initial", replay);
            equal(true, repeated.replayed());
            equal(1L, repeated.activation().revision());

            equal(1L, client.state(CONFIRMED).cursor().applied().revision());
            var cached = client.poll(PENDING, 0).orElseThrow();
            equal(2L, cached.offer().revision());
            equal("APPLICATION", winner(cached.document(), "timeout"));
            client.ack(PENDING, cached.offer());
            var next = client.poll(PENDING, 0).orElseThrow();
            equal(3L, next.offer().revision());
            equal("ENVIRONMENT", winner(next.document(), "timeout"));
            client.ack(PENDING, next.offer());

            var revoked = client.revoke(EAST, 3, "back-to-one", 1);
            equal(4L, revoked.activation().revision());
            var back = document(client, API, 4L);
            equal("ENVIRONMENT", winner(back, "timeout"));
            equal(20L, Json.integer(value(back, "timeout")));
            equal(false, field(back, "preview.only").get("present"));
            equal(5L, publish(client, EAST, 4, "after-upgrade", edit(Scope.tenant(), "new", true))
                    .activation().revision());
        }
        try (var run = server(existing, Boundary.NONE); var client = new ConfigClient(run.uri())) {
            equal(5L, client.head(EAST));
            equal(5, client.history(EAST, 1, 8).size());
            equal(true, client.publish(EAST, 0, "east-initial",
                    client.draft(EAST, 0, List.of(edit(Scope.tenant(), "timeout", 10),
                            edit(Scope.environment("prod"), "timeout", 20),
                            template(Scope.tenant(), "shown", "{{timeout}}"),
                            edit(Scope.tenant(), "preview.only", true),
                            operation(Scope.application(API), "preview.only", "MASK")))).replayed());
        }
        io(() -> server(existing, Boundary.NONE, StoreLayout.V1));
        var report = StorageAudit.verify(settings(existing));
        equal(StoreLayout.V2, report.format());
        equal(0L, report.unreferencedLayers());
        equal(6L, report.journal().frames());
        equal(0L, report.journal().incompleteBytes());
    }

    /** storage.format=v1 keeps the legacy layout writable and never creates v2 files. */
    private static void continueLegacy(Path legacy) throws Exception {
        copyStore(DISTRIBUTED.resolve("interrupted"), legacy);
        try (var run = server(legacy, Boundary.NONE, StoreLayout.V1); var client = new ConfigClient(run.uri())) {
            equal(3L, client.head(EAST));
            equal(-1L, Files.mismatch(legacy.resolve(JOURNAL), DISTRIBUTED.resolve("normal").resolve(JOURNAL)));
            equal(1L, client.head(WEST));
            equal(4L, publish(client, EAST, 3, "still-v1", edit(Scope.tenant(), "new", true)).activation().revision());
            check(!Files.exists(legacy.resolve("storage.v2")), "v1 mode created a v2 marker");
            check(!Files.exists(legacy.resolve("revisions.v2.log")), "v1 mode created a v2 journal");
            check(!Files.exists(legacy.resolve("layers.v2.log")), "v1 mode created a layer log");
        }
        var report = StorageAudit.verify(settings(legacy));
        equal(StoreLayout.V1, report.format());
        equal(5L, report.journal().frames());
    }

    /** A damaged v1 journal fails the upgrade before any v2 state is committed. */
    private static void corruptRefusesUpgrade(Path damaged) throws Exception {
        copyStore(DISTRIBUTED.resolve("normal"), damaged);
        Path journal = damaged.resolve(JOURNAL);
        byte[] all = Files.readAllBytes(journal);
        all[all.length - 1] ^= 1;
        Files.write(journal, all);
        io(() -> server(damaged, Boundary.NONE));
        equal(all.length, (int) Files.size(journal));
        check(Files.exists(damaged.resolve("storage.v1")), "v1 marker lost after failed upgrade");
        check(!Files.exists(damaged.resolve("storage.v2")), "failed upgrade committed a v2 marker");
        check(!Files.exists(damaged.resolve("revisions.v2.log")), "failed upgrade left a v2 journal");
        check(!Files.exists(damaged.resolve("layers.v2.log")), "failed upgrade left a layer log");
    }
}

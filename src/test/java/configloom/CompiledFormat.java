package configloom;

import configloom.catalog.Definition;
import configloom.catalog.Scope;
import configloom.observe.SubscriberKey;
import configloom.release.StorageAudit;
import configloom.release.StorageMigration;
import configloom.template.CompiledTemplate;
import configloom.template.TemplateProblem;
import configloom.transport.ConfigClient;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static configloom.Support.*;

/**
 * Covers the explicitly identified compiled template representation: mixed documents of v1 text
 * and compiled definitions, appending compiled definitions on top of the real v1 samples, and
 * the resumable storage migration that rewrites existing journals without changing identities.
 */
public final class CompiledFormat {
    private static final Path DISTRIBUTED = Path.of("samples/v1");
    private static final SubscriberKey CONFIRMED = new SubscriberKey(EAST, "applied");
    private static final SubscriberKey PENDING = new SubscriberKey(EAST, "pending");

    private CompiledFormat() {}

    static Map<String, Object> compiled(Scope scope, String key, String source) {
        return Json.object("scope", scope.json(), "key", key, "op", "SET",
                "kind", "COMPILED_TEMPLATE", "value", source);
    }

    static void mixedDocument() throws Exception {
        unit();
        try (var dir = new Scratch()) {
            String etag;
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                publish(client, EAST, 0, "base",
                        edit(Scope.tenant(), "timeout", 10),
                        edit(Scope.tenant(), "flag", true),
                        template(Scope.tenant(), "shown", "{{timeout}}"),
                        template(Scope.tenant(), "escaped", "\\{{timeout}}"));
                publish(client, EAST, 1, "compiled",
                        compiled(Scope.tenant(), "direct", "{{timeout}}"),
                        compiled(Scope.tenant(), "card", "timeout={{shown}}!"),
                        compiled(Scope.tenant(), "flag.copy", "{{flag}}"),
                        compiled(Scope.tenant(), "esc", "\\{{shown}}={{shown}}"));
                publish(client, EAST, 2, "text-on-compiled",
                        template(Scope.tenant(), "nested", "[{{card}}]"));
                var doc = document(client, API, null);
                equal(10L, Json.integer(value(doc, "direct")));
                equal(10L, Json.integer(value(doc, "shown")));
                equal("timeout=10!", value(doc, "card"));
                equal(true, value(doc, "flag.copy"));
                equal("{{shown}}=10", value(doc, "esc"));
                equal("[timeout=10!]", value(doc, "nested"));
                equal("{{timeout}}", value(doc, "escaped"));
                var origin = Json.map(Json.map(client.explain(API, null, "card").get("field")).get("origin"));
                var dependencies = Json.array(origin.get("dependencies"));
                equal(List.of("shown", "timeout"),
                        dependencies.stream().map(item -> Json.map(item).get("key")).toList());
                var winner = Json.map(origin.get("winner"));
                equal("TEMPLATE", Json.string(winner.get("kind")));
                equal(Json.digest(Json.object("kind", "TEMPLATE", "value", "timeout={{shown}}!")),
                        Json.string(winner.get("definition")));
                String text = client.draft(EAST, 3, List.of(template(Scope.tenant(), "eq", "x={{timeout}}")));
                String compiled = client.draft(EAST, 3, List.of(compiled(Scope.tenant(), "eq", "x={{timeout}}")));
                equal(text, compiled);
                reject("INVALID_DRAFT", () -> client.draft(EAST, 3,
                        List.of(compiled(Scope.tenant(), "bad", "{{unterminated"))));
                reject("BAD_REQUEST", () -> client.draft(EAST, 3, List.of(Json.object("scope",
                        Scope.tenant().json(), "key", "bad", "op", "SET", "kind", "COMPILED_TEMPLATE", "value", 5))));
                reject("BAD_REQUEST", () -> client.draft(EAST, 3, List.of(Json.object("scope",
                        Scope.tenant().json(), "key", "bad", "op", "SET", "kind", "WELD", "value", 1))));
                etag = client.effective(API, null, null).digest();
            }
            var records = journalBodies(dir.root.resolve("revisions.v1.log"));
            equal(3, records.size());
            equal("{{timeout}}", definition(records.get(0), "shown"));
            equal("timeout={{shown}}!", Json.string(Json.map(definition(records.get(1), "card")).get("source")));
            equal(1L, Json.integer(Json.map(definition(records.get(1), "card")).get("compiled")));
            equal(List.of(Map.of("text", "timeout="), Map.of("ref", "shown"), Map.of("text", "!")),
                    Json.map(definition(records.get(1), "card")).get("parts"));
            equal("\\{{shown}}={{shown}}", Json.string(Json.map(definition(records.get(1), "esc")).get("source")));
            check(definition(records.get(2), "card") instanceof Map, "compiled definition not carried forward");
            equal("[{{card}}]", definition(records.get(2), "nested"));
            try (var run = server(dir.root, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                var doc = document(client, API, null);
                equal(10L, Json.integer(value(doc, "direct")));
                equal("timeout=10!", value(doc, "card"));
                equal(etag, client.effective(API, null, null).digest());
            }
        }
    }

    private static void unit() {
        var text = new Definition(Definition.Kind.TEMPLATE, "{{a}}");
        var compiled = CompiledTemplate.compile("k", "{{a}}");
        equal(text.digest(), compiled.digest());
        equal(Json.object("kind", "TEMPLATE", "value", "{{a}}"), compiled.json());
        equal(new Definition(Definition.Kind.TEMPLATE, "").digest(), CompiledTemplate.compile("k", "").digest());
        equal(new Definition(Definition.Kind.TEMPLATE, "\\{{a}}").digest(),
                CompiledTemplate.compile("k", "\\{{a}}").digest());
        var tampered = new Definition(Definition.Kind.TEMPLATE,
                Json.object("compiled", 1, "source", "{{a}}", "parts", List.of(Map.of("ref", "b"))));
        try {
            configloom.template.ReferenceGraph.bind(Map.of("k", tampered), new Metrics());
            throw new AssertionError("accepted compiled template whose parts differ from source");
        } catch (TemplateProblem expected) {
            equal("TEMPLATE_COMPILED", Json.string(expected.json().get("code")));
        }
        for (Object broken : List.of(
                Json.object("compiled", 2, "source", "x", "parts", List.of()),
                Json.object("compiled", 1, "parts", List.of()),
                Json.object("compiled", 1, "source", "x", "parts", List.of(), "extra", true))) {
            try {
                new Definition(Definition.Kind.TEMPLATE, broken);
                throw new AssertionError("accepted malformed compiled template " + broken);
            } catch (IllegalArgumentException expected) {
                check(!expected.getMessage().isBlank(), "missing compiled template explanation");
            }
        }
    }

    static void realV1Append() throws Exception {
        try (var dir = new Scratch()) {
            var imported = dir.root.resolve("imported");
            copy(DISTRIBUTED.resolve("interrupted"), imported);
            String etag = Files.readString(DISTRIBUTED.resolve("effective-etag.txt")).strip();
            String compiledEtag;
            try (var run = server(imported, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(3L, client.head(EAST));
                equal(etag.replace("\"", ""), client.effective(API, 3L, null).digest());
                var origin = Json.map(Json.map(client.explain(API, 3L, "shown").get("field")).get("origin"));
                equal(Json.digest(Json.object("kind", "TEMPLATE", "value", "{{timeout}}")),
                        Json.string(Json.map(origin.get("winner")).get("definition")));
                publish(client, EAST, 3, "compiled-on-v1",
                        compiled(Scope.tenant(), "direct", "{{timeout}}"),
                        compiled(Scope.tenant(), "card", "shown={{shown}}"),
                        compiled(Scope.tenant(), "esc", "\\{{shown}}"));
                var doc = document(client, API, 4L);
                equal(20L, Json.integer(value(doc, "direct")));
                equal("shown=20", value(doc, "card"));
                equal("{{shown}}", value(doc, "esc"));
                var card = Json.map(Json.map(client.explain(API, 4L, "card").get("field")).get("origin"));
                equal(List.of("shown", "timeout"), Json.array(card.get("dependencies"))
                        .stream().map(item -> Json.map(item).get("key")).toList());
                compiledEtag = client.effective(API, 4L, null).digest();
            }
            try (var run = server(imported, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(4L, client.head(EAST));
                equal(etag.replace("\"", ""), client.effective(API, 3L, null).digest());
                equal(compiledEtag, client.effective(API, 4L, null).digest());
                var doc = document(client, API, 4L);
                equal(20L, Json.integer(value(doc, "direct")));
                equal("shown=20", value(doc, "card"));
            }
        }
    }

    static void migration() throws Exception {
        try (var dir = new Scratch()) {
            var first = dir.root.resolve("first");
            var second = dir.root.resolve("second");
            copy(DISTRIBUTED.resolve("normal"), first);
            copy(DISTRIBUTED.resolve("normal"), second);
            String doc1 = StorageAudit.document(settings(first), API, 1).digest();
            String doc3 = StorageAudit.document(settings(first), API, 3).digest();

            var appends = new AtomicInteger();
            Boundary cut = point -> {
                if (point == Boundary.Point.MIGRATION_AFTER_FRAME && appends.incrementAndGet() == 2) {
                    throw new IOException("cut migration");
                }
            };
            io(() -> StorageMigration.migrate(settings(first), cut));
            check(Files.exists(first.resolve("revisions.v1.log.migration")), "migration temp missing after cut");
            equal(-1L, Files.mismatch(first.resolve("revisions.v1.log"),
                    DISTRIBUTED.resolve("normal").resolve("revisions.v1.log")));

            var tempFile = first.resolve("revisions.v1.log.migration");
            Files.write(tempFile, ByteBuffer.allocate(Integer.BYTES).putInt(100).array(),
                    java.nio.file.StandardOpenOption.APPEND);
            Files.write(tempFile, new byte[3], java.nio.file.StandardOpenOption.APPEND);

            var resumed = StorageMigration.migrate(settings(first), Boundary.NONE);
            equal(4L, resumed.records());
            equal(2L, resumed.resumed());
            equal(3L, resumed.rewritten());
            equal(3L, resumed.converted());
            equal(0L, resumed.droppedTailBytes());
            equal(true, resumed.migrated());
            check(!Files.exists(first.resolve("revisions.v1.log.migration")), "migration temp left behind");

            var clean = StorageMigration.migrate(settings(second), Boundary.NONE);
            equal(0L, clean.resumed());
            equal(4L, clean.records());
            equal(-1L, Files.mismatch(first.resolve("revisions.v1.log"), second.resolve("revisions.v1.log")));

            var original = journalBodies(DISTRIBUTED.resolve("normal").resolve("revisions.v1.log"));
            var migrated = journalBodies(second.resolve("revisions.v1.log"));
            equal(4, migrated.size());
            check(Arrays.equals(original.get(1), migrated.get(1)), "untouched west record changed bytes");
            var shown = Json.map(definition(migrated.get(0), "shown"));
            equal(1L, Json.integer(shown.get("compiled")));
            equal("{{timeout}}", Json.string(shown.get("source")));
            equal(List.of(Map.of("ref", "timeout")), shown.get("parts"));

            equal(doc1, StorageAudit.document(settings(second), API, 1).digest());
            equal(doc3, StorageAudit.document(settings(second), API, 3).digest());
            var audit = StorageAudit.verify(settings(second));
            equal(4L, audit.journal().frames());
            equal(0L, audit.journal().incompleteBytes());

            try (var run = server(second, Boundary.NONE); var client = new ConfigClient(run.uri())) {
                equal(3L, client.head(EAST));
                equal(doc3, client.effective(API, 3L, null).digest());
                equal(1L, client.state(CONFIRMED).cursor().applied().revision());
                var cached = client.poll(PENDING, 0).orElseThrow();
                equal(2L, cached.offer().revision());
                equal("APPLICATION", winner(cached.document(), "timeout"));
                client.ack(PENDING, cached.offer());
                equal(4L, publish(client, EAST, 3, "after-migration",
                        edit(Scope.tenant(), "new", true)).activation().revision());
            }
            var again = StorageMigration.migrate(settings(second), Boundary.NONE);
            equal(false, again.migrated());
            equal(0L, again.converted());

            var torn = dir.root.resolve("torn");
            copy(DISTRIBUTED.resolve("interrupted"), torn);
            long tail = StorageAudit.verify(settings(torn)).journal().incompleteBytes();
            check(tail > 0, "interrupted sample lacks a torn tail");
            var repaired = StorageMigration.migrate(settings(torn), Boundary.NONE);
            equal(tail, repaired.droppedTailBytes());
            equal(4L, repaired.records());
            equal(0L, StorageAudit.verify(settings(torn)).journal().incompleteBytes());
            equal(doc3, StorageAudit.document(settings(torn), API, 3).digest());
        }
    }

    private static Object definition(byte[] record, String key) {
        var material = Json.map(Json.map(Json.parse(record)).get("material"));
        for (Object raw : Json.array(material.get("layers"))) {
            var definitions = Json.map(Json.map(raw).get("definitions"));
            if (definitions.containsKey(key)) return Json.map(definitions.get(key)).get("value");
        }
        throw new AssertionError("definition " + key + " not found in record");
    }

    private static List<byte[]> journalBodies(Path journal) throws IOException {
        var bodies = new ArrayList<byte[]>();
        ByteBuffer buffer = ByteBuffer.wrap(Files.readAllBytes(journal));
        check(buffer.getInt() == 0x434c5231, "journal magic mismatch");
        buffer.getInt();
        while (buffer.remaining() >= Integer.BYTES) {
            int length = buffer.getInt();
            if (buffer.remaining() < (long) length + Integer.BYTES) break;
            byte[] body = new byte[length];
            buffer.get(body);
            buffer.getInt();
            bodies.add(body);
        }
        return bodies;
    }

    private static void copy(Path source, Path target) throws IOException {
        try (var files = Files.walk(source)) {
            for (Path path : files.sorted().toList()) {
                if (path.getFileName().toString().equals("broker.lock")) continue;
                Path destination = target.resolve(source.relativize(path));
                if (Files.isDirectory(path)) Files.createDirectory(destination);
                else Files.copy(path, destination);
            }
        }
    }
}

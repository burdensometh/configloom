package configloom.release;

import configloom.Boundary;
import configloom.Json;
import configloom.Metrics;
import configloom.Settings;
import configloom.catalog.LayerSet;
import configloom.catalog.TenantKey;
import configloom.store.DataRoot;
import configloom.store.RevisionJournal;
import configloom.template.CompiledTemplate;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Rewrites a stopped data directory so stored template definitions use the explicitly identified
 * compiled representation. Definition digests are computed from the canonical text form, so every
 * revision, activation and confirmed offer keeps its original identity. Conversion runs through a
 * temporary journal that is atomically moved over revisions.v1.log once complete; an interrupted
 * run is resumed by validating and keeping the already converted prefix.
 */
public final class StorageMigration {
    public record Report(long records, long resumed, long rewritten, long converted,
                         long droppedTailBytes, boolean migrated) {
        public Map<String, Object> json() {
            return Json.object("records", records, "resumedRecords", resumed,
                    "rewrittenRecords", rewritten, "convertedDefinitions", converted,
                    "droppedTailBytes", droppedTailBytes, "migrated", migrated);
        }
    }

    private record Migrated(Revision revision, long converted) {}

    private StorageMigration() {}

    public static Report migrate(Settings settings, Boundary boundary) throws IOException {
        Path data = settings.data();
        if (!Files.isDirectory(data)) throw new IOException("migration directory does not exist");
        try (var root = DataRoot.open(data)) {
            Path journal = root.journal();
            Path temp = journal.resolveSibling(journal.getFileName() + ".migration");
            if (!Files.isRegularFile(journal)) {
                if (Files.exists(temp)) throw new IOException("migration temp exists without its journal");
                return new Report(0, 0, 0, 0, 0, false);
            }
            var worker = new Worker(journal, temp, boundary);
            return worker.run();
        }
    }

    private static Migrated migrate(Revision revision) {
        long converted = 0;
        var layers = new ArrayList<>();
        for (Object raw : Json.array(revision.material().stored().get("layers"))) {
            var layer = Json.map(raw);
            var definitions = new TreeMap<String, Object>();
            for (var entry : Json.map(layer.get("definitions")).entrySet()) {
                var definition = Json.map(entry.getValue());
                Object value = definition.get("value");
                if ("TEMPLATE".equals(definition.get("kind")) && value instanceof String source) {
                    definitions.put(entry.getKey(), CompiledTemplate.compile(entry.getKey(), source).stored());
                    converted++;
                } else {
                    definitions.put(entry.getKey(), definition);
                }
            }
            layers.add(Json.object("scope", layer.get("scope"), "definitions", definitions));
        }
        if (converted == 0) return new Migrated(revision, 0);
        var material = LayerSet.parse(Json.object("tenant", revision.tenant().value(), "layers", layers));
        return new Migrated(new Revision(material, revision.receipt()), converted);
    }

    private static final class Worker {
        private final Path journal;
        private final Path temp;
        private final Boundary boundary;
        private final Map<TenantKey, TenantHistory> histories = new HashMap<>();
        private final List<byte[]> prefix = new ArrayList<>();
        private RevisionJournal tempJournal;
        private long records;
        private long resumed;
        private long rewritten;
        private long converted;

        Worker(Path journal, Path temp, Boundary boundary) {
            this.journal = journal;
            this.temp = temp;
            this.boundary = boundary;
        }

        Report run() throws IOException {
            tempJournal = openTemp();
            var scan = RevisionJournal.inspectFrames(journal, this::process);
            if (resumed != prefix.size()) {
                throw new IOException("migration temp holds more records than the journal; remove " + temp);
            }
            if (converted == 0) {
                Files.deleteIfExists(temp);
                return new Report(records, resumed, 0, 0, 0, false);
            }
            var verified = new HashMap<TenantKey, TenantHistory>();
            long[] checked = {0};
            RevisionJournal.inspect(temp, revision -> {
                try {
                    verified.computeIfAbsent(revision.tenant(), TenantHistory::new).install(revision);
                } catch (IOException invalid) {
                    throw new IOException("migrated journal failed verification: " + invalid.getMessage(), invalid);
                }
                checked[0]++;
            });
            if (checked[0] != records) throw new IOException("migrated journal record count differs");
            Files.move(temp, journal, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            try (var directory = FileChannel.open(journal.getParent(), StandardOpenOption.READ)) {
                directory.force(true);
            }
            return new Report(records, resumed, rewritten, converted, scan.incompleteBytes(), true);
        }

        private RevisionJournal openTemp() throws IOException {
            try {
                return new RevisionJournal(temp, Boundary.NONE, new Metrics(),
                        revision -> prefix.add(Json.bytes(revision.json())));
            } catch (IOException damaged) {
                Files.delete(temp);
                prefix.clear();
                return new RevisionJournal(temp, Boundary.NONE, new Metrics(),
                        revision -> prefix.add(Json.bytes(revision.json())));
            }
        }

        private void process(byte[] body) throws IOException {
            Revision revision = Revision.parse(canonical(body));
            histories.computeIfAbsent(revision.tenant(), TenantHistory::new).install(revision);
            Migrated migrated = migrate(revision);
            byte[] out = migrated.converted() == 0 ? body : Json.bytes(migrated.revision().json());
            records++;
            converted += migrated.converted();
            if (migrated.converted() > 0) rewritten++;
            if (records <= prefix.size()) {
                if (!Arrays.equals(out, prefix.get((int) records - 1))) {
                    throw new IOException("migration temp does not match the journal; remove " + temp);
                }
                resumed++;
            } else {
                tempJournal.append(out);
                boundary.at(Boundary.Point.MIGRATION_AFTER_FRAME);
            }
        }

        private static Object canonical(byte[] body) throws IOException {
            Object parsed;
            try {
                parsed = Json.parse(body);
            } catch (IllegalArgumentException malformed) {
                throw new IOException("invalid canonical JSON record", malformed);
            }
            if (!Arrays.equals(Json.bytes(parsed), body)) throw new IOException("record is not canonical JSON");
            return parsed;
        }
    }
}

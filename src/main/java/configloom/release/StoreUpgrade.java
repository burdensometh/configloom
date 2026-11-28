package configloom.release;

import configloom.Boundary;
import configloom.Metrics;
import configloom.catalog.ContextCatalog;
import configloom.catalog.TenantKey;
import configloom.store.DataRoot;
import configloom.store.LayerLog;
import configloom.store.RevisionJournal;
import configloom.store.RevisionJournalV2;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;

/**
 * One-shot, crash-safe conversion of a v1 data root to the v2 layout. The v1 journal is
 * replayed and validated with the same history rules a normal open applies, then every
 * revision is rewritten as digest-referencing v2 frames with each scope layer stored once.
 * The v1 files stay authoritative until the v2 marker is committed, so an interrupted
 * upgrade simply runs again; a revision that was published never leaves the journal it
 * was committed to until its replacement is fully durable.
 */
public final class StoreUpgrade {
    private StoreUpgrade() {}

    public static void migrate(DataRoot root, ContextCatalog catalog, Boundary boundary, Metrics metrics)
            throws IOException {
        var histories = new HashMap<TenantKey, TenantHistory>();
        var revisions = new ArrayList<Revision>();
        new RevisionJournal(root.journalV1(), Boundary.NONE, metrics, revision -> {
            if (!catalog.tenants().contains(revision.tenant())) {
                throw new IOException("persisted tenant missing from configured contexts");
            }
            histories.computeIfAbsent(revision.tenant(), TenantHistory::new).install(revision);
            revisions.add(revision);
        });
        // Leftover v2 files can only come from an interrupted earlier attempt: the v1 marker
        // still exists, so they were never committed and may be replaced.
        Files.deleteIfExists(root.journalV2());
        Files.deleteIfExists(root.layersV2());
        var layers = new LayerLog(root.layersV2(), metrics);
        var journal = new RevisionJournalV2(root.journalV2(), layers, Boundary.NONE, metrics, ignored -> {});
        for (Revision revision : revisions) {
            journal.append(revision);
        }
        boundary.at(Boundary.Point.UPGRADE_BEFORE_COMMIT);
        root.commitV2();
        boundary.at(Boundary.Point.UPGRADE_AFTER_COMMIT);
        root.cleanV1();
    }
}

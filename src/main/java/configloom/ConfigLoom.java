package configloom;

import configloom.observe.ObservationService;
import configloom.release.ReleaseService;
import configloom.release.StoreUpgrade;
import configloom.store.DataRoot;
import configloom.store.LayerLog;
import configloom.store.ObservationStore;
import configloom.store.RevisionJournal;
import configloom.store.RevisionJournalV2;
import configloom.store.RevisionLog;
import configloom.store.StoreLayout;

import java.io.IOException;
import java.time.Clock;

public final class ConfigLoom implements AutoCloseable {
    private final DataRoot root;
    private final ReleaseService releases;
    private final ObservationService observations;
    private final Metrics metrics = new Metrics();

    private ConfigLoom(DataRoot root, Settings settings, Clock clock, Boundary boundary) throws IOException {
        this.root = root;
        StoreLayout layout = root.layout();
        if (layout == StoreLayout.V1 && settings.storageFormat() == StoreLayout.V2) {
            StoreUpgrade.migrate(root, settings.catalog(), boundary, metrics);
            layout = StoreLayout.V2;
        }
        if (layout != settings.storageFormat()) {
            throw new IOException("data directory holds " + layout.property()
                    + " storage but storage.format=" + settings.storageFormat().property() + " is configured");
        }
        if (layout == StoreLayout.V2) root.cleanV1();
        StoreLayout opened = layout;
        releases = new ReleaseService(settings.catalog(), visitor -> journal(root, opened, visitor, boundary),
                boundary, metrics, clock, settings.documentLimit());
        var store = new ObservationStore(root.observations(), boundary, metrics);
        observations = new ObservationService(releases, store, settings.catalog(), clock, boundary, metrics);
        root.initializeMarker();
    }

    private RevisionLog journal(DataRoot root, StoreLayout layout, RevisionJournal.Visitor visitor,
                                Boundary boundary) throws IOException {
        return switch (layout) {
            case V1 -> new RevisionJournal(root.journalV1(), boundary, metrics, visitor);
            case V2 -> new RevisionJournalV2(root.journalV2(), new LayerLog(root.layersV2(), metrics),
                    boundary, metrics, visitor);
        };
    }

    public static ConfigLoom open(Settings settings, Clock clock, Boundary boundary) throws IOException {
        DataRoot root = DataRoot.open(settings.data(), settings.storageFormat());
        try {
            return new ConfigLoom(root, settings, clock, boundary);
        } catch (IOException | RuntimeException error) {
            try {
                root.close();
            } catch (IOException close) {
                error.addSuppressed(close);
            }
            throw error;
        }
    }

    public ReleaseService releases() {
        return releases;
    }

    public ObservationService observations() {
        return observations;
    }

    public Metrics metrics() {
        return metrics;
    }

    @Override
    public void close() throws IOException {
        root.close();
    }
}

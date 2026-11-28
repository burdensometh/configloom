package configloom;

import configloom.Boundary;
import configloom.Metrics;
import configloom.Settings;
import configloom.observe.ObservationService;
import configloom.release.ReleaseService;
import configloom.store.DataRoot;
import configloom.store.ObservationStore;

import java.io.IOException;
import java.time.Clock;

public final class ConfigLoom implements AutoCloseable {
    private final DataRoot root;
    private final ReleaseService releases;
    private final ObservationService observations;
    private final Metrics metrics = new Metrics();

    private ConfigLoom(DataRoot root, Settings settings, Clock clock, Boundary boundary) throws IOException {
        this.root = root;
        releases = new ReleaseService(settings.catalog(), root.journal(), boundary, metrics, clock,
                settings.documentLimit(), settings.groupCommit());
        var store = new ObservationStore(root.observations(), boundary, metrics);
        observations = new ObservationService(releases, store, settings.catalog(), clock, boundary, metrics);
        root.initializeMarker();
    }

    public static ConfigLoom open(Settings settings, Clock clock, Boundary boundary) throws IOException {
        DataRoot root = DataRoot.open(settings.data());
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

package configloom.release;

import configloom.Boundary;
import configloom.Json;
import configloom.Metrics;
import configloom.Settings;
import configloom.catalog.ContextKey;
import configloom.catalog.TenantKey;
import configloom.observe.Offer;
import configloom.observe.SubscriptionState;
import configloom.resolve.DocumentResolver;
import configloom.resolve.EffectiveDocument;
import configloom.store.LayerLog;
import configloom.store.ObservationStore;
import configloom.store.RevisionJournal;
import configloom.store.RevisionJournalV2;
import configloom.store.StorageReadLease;
import configloom.store.StoreLayout;
import configloom.template.TemplateProblem;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class StorageAudit {
    public record TenantReport(String tenant, long head, long publications, long revocations,
                               int contexts, int subscriptions, int confirmed, int pending) {
        Map<String, Object> json() {
            return Json.object("tenant", tenant, "head", head, "publications", publications, "revocations", revocations,
                    "contexts", contexts, "subscriptions", subscriptions, "confirmed", confirmed, "pending", pending);
        }
    }

    public record Report(StoreLayout format, RevisionJournal.Scan journal, RevisionJournal.Scan layers,
                         long unreferencedLayers, List<TenantReport> tenants, long ignoredTemps) {
        public Map<String, Object> json() {
            return Json.object("version", format == StoreLayout.V2 ? 2 : 1,
                    "completeRecords", journal.frames(), "completeBytes", journal.completeBytes(),
                    "fileBytes", journal.fileBytes(), "incompleteBytes", journal.incompleteBytes(),
                    "layerRecords", layers.frames(), "layerBytes", layers.completeBytes(),
                    "layerFileBytes", layers.fileBytes(), "layerIncompleteBytes", layers.incompleteBytes(),
                    "unreferencedLayers", unreferencedLayers,
                    "ignoredCursorTempFiles", ignoredTemps,
                    "tenants", tenants.stream().map(TenantReport::json).toList());
        }
    }

    private record Loaded(RevisionJournal.Scan journal, RevisionJournal.Scan layers, long unreferenced) {}

    private record DocumentKey(ContextKey context, long revision) {}

    private static final class Counts {
        private long revocations;
        private long publications;
        private int subscriptions;
        private int confirmed;
        private int pending;
    }

    private final Settings settings;
    private final Map<TenantKey, TenantHistory> histories = new TreeMap<>();
    private final Map<TenantKey, Counts> totals = new TreeMap<>();
    private final DocumentResolver resolver;
    private final Map<DocumentKey, String> digests = new HashMap<>();

    private StorageAudit(Settings settings) {
        this.settings = settings;
        resolver = new DocumentResolver(new Metrics(), Boundary.NONE, settings.documentLimit());
        for (TenantKey tenant : settings.catalog().tenants()) {
            histories.put(tenant, new TenantHistory(tenant));
            totals.put(tenant, new Counts());
        }
    }

    public static Report verify(Settings settings) throws IOException {
        try (var lease = StorageReadLease.open(settings.data())) {
            return new StorageAudit(settings).verify();
        }
    }

    private Report verify() throws IOException {
        Path data = settings.data();
        Path cursorDirectory = data.resolve("subscriptions");
        StoreLayout layout = layout(data);
        var loaded = load(layout);
        for (var tenant : histories.values()) {
            Revision head = tenant.head();
            for (ContextKey context : settings.catalog().contexts(head.tenant())) {
                digest(head, context);
            }
        }
        for (var subscription : ObservationStore.inspect(cursorDirectory, 8192)) {
            verifyCursor(subscription);
        }
        var report = totals.entrySet().stream().map(entry -> {
            TenantKey tenant = entry.getKey();
            Counts count = entry.getValue();
            return new TenantReport(tenant.value(), histories.get(tenant).head().number(),
                    count.publications, count.revocations, settings.catalog().contexts(tenant).size(),
                    count.subscriptions, count.confirmed, count.pending);
        }).toList();
        try (var fileTree = Files.walk(cursorDirectory, 2)) {
            long temporary = fileTree.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".tmp")).count();
            return new Report(layout, loaded.journal(), loaded.layers(), loaded.unreferenced(), report, temporary);
        }
    }

    private static StoreLayout layout(Path data) throws IOException {
        StoreLayout detected = StoreLayout.detect(data);
        if (detected == null) throw new IOException("ConfigLoom storage is not initialized");
        return detected;
    }

    public static EffectiveDocument document(Settings settings, ContextKey context, long revision) throws IOException {
        settings.catalog().require(context);
        try (var lease = StorageReadLease.open(settings.data())) {
            var audit = new StorageAudit(settings);
            audit.load(layout(settings.data()));
            return audit.resolve(audit.history(context.tenant()).require(revision), context);
        }
    }

    private Loaded load(StoreLayout layout) throws IOException {
        Path data = settings.data();
        if (layout == StoreLayout.V2) {
            var layers = LayerLog.inspect(data.resolve("layers.v2.log"));
            var referenced = new HashSet<String>();
            var scan = RevisionJournalV2.inspect(data.resolve("revisions.v2.log"), layers.layers(), revision -> {
                install(revision);
                revision.material().layers().forEach((scope, definitions) ->
                        referenced.add(LayerLog.digest(revision.tenant(), scope, definitions)));
            });
            long unreferenced = layers.layers().keySet().stream().filter(digest -> !referenced.contains(digest)).count();
            return new Loaded(scan, layers.scan(), unreferenced);
        }
        var scan = RevisionJournal.inspect(data.resolve("revisions.v1.log"), this::install);
        return new Loaded(scan, new RevisionJournal.Scan(0, 0, 0), 0);
    }

    private void install(Revision revision) throws IOException {
        history(revision.tenant()).install(revision);
        Counts counts = totals.get(revision.tenant());
        if (revision.receipt().activation().kind() == Activation.Kind.PUBLISH) counts.publications++;
        else counts.revocations++;
    }

    private TenantHistory history(TenantKey tenant) throws IOException {
        TenantHistory result = histories.get(tenant);
        if (result == null) throw new IOException("unknown tenant in disk state " + tenant.value());
        return result;
    }

    private void verifyCursor(SubscriptionState state) throws IOException {
        ContextKey context = state.context();
        try {
            settings.catalog().require(context);
            var counts = totals.get(context.tenant());
            counts.subscriptions++;
            if (state.cursor() != null) {
                verifyOffer(context, state.cursor().applied());
                counts.confirmed++;
            }
            if (state.pending() != null) {
                verifyOffer(context, state.pending());
                counts.pending++;
            }
        } catch (IOException | configloom.Problem error) {
            throw new IOException("invalid subscription " + state.subscriber().id() + ": " + error.getMessage(), error);
        }
    }

    private void verifyOffer(ContextKey context, Offer offer) throws IOException {
        Revision revision = history(context.tenant()).require(offer.revision());
        if (!offer.digest().equals(digest(revision, context))) {
            throw new IOException("offer digest differs from effective document " + offer.revision());
        }
    }

    private String digest(Revision revision, ContextKey context) throws IOException {
        var key = new DocumentKey(context, revision.number());
        String known = digests.get(key);
        if (known != null) return known;
        String digest = resolve(revision, context).digest();
        digests.put(key, digest);
        return digest;
    }

    private EffectiveDocument resolve(Revision revision, ContextKey context) throws IOException {
        try {
            return resolver.resolve(revision.material(), context, revision.number());
        } catch (TemplateProblem | configloom.Problem error) {
            throw new IOException("unresolvable context " + context + " at revision " + revision.number(), error);
        }
    }
}

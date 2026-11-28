package configloom.release;

import configloom.catalog.ContextCatalog;
import configloom.catalog.ContextKey;
import configloom.catalog.DraftNormalizer;
import configloom.catalog.DraftPatch;
import configloom.catalog.LayerSet;
import configloom.catalog.Names;
import configloom.catalog.TenantKey;
import configloom.Boundary;
import configloom.Json;
import configloom.Metrics;
import configloom.Problem;
import configloom.resolve.DocumentResolver;
import configloom.resolve.EffectiveDocument;
import configloom.store.RevisionJournal;
import configloom.template.TemplateProblem;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

public final class ReleaseService {
    public record Result(CommandReceipt receipt, boolean replayed) {
        public Map<String, Object> json() {
            return receipt.json(replayed);
        }
    }

    private final ContextCatalog catalog;
    private final DraftNormalizer normalizer;
    private final DocumentResolver resolver;
    private final ReleaseValidator validator;
    private final Map<TenantKey, TenantHistory> tenants = new TreeMap<>();
    private final DraftShelf drafts = new DraftShelf();
    private final ReentrantLock lock = new ReentrantLock();
    private final RevisionJournal journal;
    private final Boundary boundary;
    private final Metrics metrics;
    private final Clock clock;
    private volatile IOException fenced;
    private volatile Consumer<Activation> notify = activation -> {};

    public ReleaseService(ContextCatalog catalog, Path path, Boundary boundary, Metrics metrics,
                          Clock clock, int documentBytes) throws IOException {
        this.catalog = catalog;
        this.boundary = boundary;
        this.metrics = metrics;
        this.clock = clock;
        normalizer = new DraftNormalizer(catalog);
        resolver = new DocumentResolver(metrics, boundary, documentBytes);
        validator = new ReleaseValidator(resolver, catalog, metrics);
        for (var tenant : catalog.tenants()) tenants.put(tenant, new TenantHistory(tenant));
        journal = new RevisionJournal(path, boundary, metrics, this::restore);
        for (var history : tenants.values()) {
            if (!validator.check(history.head().material(), history.head().number()).valid()) {
                throw new IOException("current release cannot resolve configured contexts for " + history.head().tenant().value());
            }
        }
    }

    private void restore(Revision revision) throws IOException {
        TenantHistory history = tenants.get(revision.tenant());
        if (history == null) throw new IOException("persisted tenant missing from configured contexts");
        history.install(revision);
    }

    public void onActivation(Consumer<Activation> listener) {
        notify = java.util.Objects.requireNonNull(listener);
    }

    public DraftPatch draft(TenantKey tenant, long base, Object edits) {
        DraftPatch normalized = normalizer.normalize(tenant, base, edits);
        lock.lock();
        try {
            healthy();
            history(tenant).require(base);
            drafts.save(normalized);
            return normalized;
        } finally {
            lock.unlock();
        }
    }

    public ReleaseValidator.Summary preview(TenantKey tenant, List<String> draftIds) throws IOException {
        LayerSet candidate;
        long base;
        lock.lock();
        try {
            healthy();
            DraftPatch batch = batch(tenant, draftIds);
            base = batch.base();
            candidate = history(tenant).require(base).material().edit(batch);
        } finally {
            lock.unlock();
        }
        return validator.check(candidate, base);
    }

    public Result publish(TenantKey tenant, long expectedHead, String key, List<String> draftIds) throws IOException {
        List<String> members = DraftBatch.members(draftIds);
        return commit(tenant, expectedHead, key, Activation.Kind.PUBLISH, DraftBatch.digest(members), members, null);
    }

    public Result revoke(TenantKey tenant, long expectedHead, String key, long target) throws IOException {
        if (target < 0) throw new IllegalArgumentException("negative revoke target");
        return commit(tenant, expectedHead, key, Activation.Kind.REVOKE, null, List.of(), target);
    }

    private Result commit(TenantKey tenant, long expectedHead, String key, Activation.Kind kind, String draftId,
                          List<String> members, Long target) throws IOException {
        if (expectedHead < 0) throw new IllegalArgumentException("negative expected head");
        Names.id(key, "request key");
        String fingerprint = CommandReceipt.fingerprint(tenant.value(), kind, expectedHead, draftId, target);
        Result result;
        lock.lock();
        try {
            healthy();
            TenantHistory history = history(tenant);
            CommandReceipt existing = history.receipt(key);
            if (existing != null) {
                if (!existing.commandDigest().equals(fingerprint)) {
                    throw Problem.conflict("REQUEST_CONFLICT", "request key already has a different command");
                }
                result = new Result(existing, true);
            } else {
                Revision previous = history.head();
                if (expectedHead != previous.number()) {
                    throw new Problem(409, "HEAD_CHANGED", "expected head is stale",
                            Json.object("expected", expectedHead, "actual", previous.number()));
                }
                if (expectedHead == Long.MAX_VALUE) throw new Problem(507, "REVISION_LIMIT", "revision space exhausted");
                LayerSet material = candidate(tenant, history, previous, kind, members, target);
                result = persist(history, material, expectedHead, key, kind, draftId, target, fingerprint);
            }
        } finally {
            lock.unlock();
        }

        if (!result.replayed()) boundary.at(Boundary.Point.HEAD_BEFORE_NOTIFY);
        // A replay can repair a notification lost after the durable head became visible.
        notify.accept(result.receipt().activation());
        return result;
    }

    /**
     * Evaluates the whole draft set as one candidate. Members are merged before the
     * overlay, so drafts that individually miss a reference can complement each other.
     */
    private LayerSet candidate(TenantKey tenant, TenantHistory history, Revision previous,
                               Activation.Kind kind, List<String> members, Long target) {
        if (kind == Activation.Kind.REVOKE) return history.require(target).material();
        if (members.isEmpty()) throw new IllegalArgumentException("publish requires at least one draft");
        var patches = new ArrayList<DraftPatch>(members.size());
        for (String member : members) patches.add(drafts.require(tenant, member));
        for (DraftPatch patch : patches) {
            if (patch.base() != previous.number()) {
                throw Problem.conflict("DRAFT_BASE_CHANGED", "draft was created against a different head");
            }
        }
        DraftPatch merged = DraftBatch.merge(tenant, previous.number(), patches, DraftBatch.digest(members));
        return previous.material().edit(merged);
    }

    private DraftPatch batch(TenantKey tenant, List<String> draftIds) {
        List<String> members = DraftBatch.members(draftIds);
        var patches = new ArrayList<DraftPatch>(members.size());
        for (String member : members) patches.add(drafts.require(tenant, member));
        long base = patches.getFirst().base();
        for (DraftPatch patch : patches) {
            if (patch.base() != base) {
                throw Problem.conflict("DRAFT_BASE_CHANGED", "drafts were created against different heads");
            }
        }
        return DraftBatch.merge(tenant, base, patches, DraftBatch.digest(members));
    }

    private Result persist(TenantHistory history, LayerSet material, long parent, String key, Activation.Kind kind,
                           String draftId, Long target, String fingerprint) throws IOException {
        long number = parent + 1;
        var checks = validator.check(material, number);
        if (!checks.valid()) {
            throw new Problem(422, "INVALID_CANDIDATE", "candidate cannot resolve all contexts", checks.json());
        }
        var activation = new Activation(material.tenant(), number, parent, kind, target, draftId, material.digest(),
                Math.max(0, clock.millis()));
        var receipt = new CommandReceipt(key, fingerprint, activation);
        var revision = new Revision(material, receipt);
        byte[] bytes = Json.bytes(revision.json());
        if (bytes.length > RevisionJournal.MAX_RECORD) {
            throw new Problem(413, "REVISION_LIMIT", "full stored revision exceeds journal frame limit");
        }
        try {
            journal.append(bytes);
            history.install(revision);
        } catch (IOException failure) {
            fenced = failure;
            throw failure;
        }
        metrics.increment(Metrics.Count.ACTIVATIONS);
        return new Result(receipt, false);
    }

    public EffectiveDocument effective(ContextKey context, Long number) throws IOException {
        catalog.require(context);
        Revision selected;
        lock.lock();
        try {
            healthy();
            TenantHistory history = history(context.tenant());
            selected = number == null ? history.head() : history.require(number);
        } finally {
            lock.unlock();
        }
        try {
            return resolver.resolve(selected.material(), context, selected.number());
        } catch (TemplateProblem invalid) {
            throw new Problem(422, "INVALID_CONTEXT", "selected revision cannot resolve this context", invalid.json());
        }
    }

    public long head(TenantKey tenant) {
        lock.lock();
        try {
            healthy();
            return history(tenant).head().number();
        } finally {
            lock.unlock();
        }
    }

    public List<Activation> activations(TenantKey tenant, long from, int limit) {
        if (from < 0 || limit < 1 || limit > 256) throw new IllegalArgumentException("invalid history page");
        lock.lock();
        try {
            healthy();
            return history(tenant).history(from, limit);
        } finally {
            lock.unlock();
        }
    }

    private TenantHistory history(TenantKey tenant) {
        TenantHistory result = tenants.get(tenant);
        if (result == null) throw Problem.missing("UNKNOWN_TENANT", "tenant is not registered");
        return result;
    }

    public void requireReadable() {
        healthy();
    }

    private void healthy() {
        if (fenced != null) throw new Problem(503, "RELEASE_FENCED", "revision storage requires restart");
    }
}

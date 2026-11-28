package configloom.observe;

import configloom.catalog.ContextCatalog;
import configloom.catalog.ContextKey;
import configloom.catalog.Names;
import configloom.Boundary;
import configloom.Json;
import configloom.Metrics;
import configloom.Problem;
import configloom.release.ReleaseService;
import configloom.resolve.EffectiveDocument;
import configloom.store.ObservationStore;

import java.io.IOException;
import java.time.Clock;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

public final class ObservationService {
    private static final int MAX_SUBSCRIPTIONS = 8192;

    public record Delivery(Offer offer, EffectiveDocument document) {
        public Map<String, Object> json() {
            return Json.object("offer", offer.json(), "effective", document.json());
        }
    }

    public record Acknowledged(ObservedCursor cursor, boolean replayed) {
        public Map<String, Object> json() {
            return Json.object("cursor", cursor.json(), "replayed", replayed);
        }
    }

    private static final class Cell {
        private final ReentrantLock lock = new ReentrantLock();
        private SubscriptionState state;
        private IOException fenced;
        // Best-effort catch-up scan frontier. It never advances the durable applied cursor: it only
        // remembers that every revision in (baseline, through] resolves to one digest, so an idle or
        // slow catch-up poll does not re-resolve already-scanned unchanged revisions. Revisions are
        // immutable, so a recorded run stays valid; it is only reused for the exact baseline it was
        // built from, so a later acknowledgement simply builds a fresh run.
        private Long scannedBaseline;
        private long scannedThrough = -1;
        private String scannedDigest;

        Cell(SubscriptionState state) {
            this.state = state;
        }

        void healthy() {
            if (fenced != null) throw new Problem(503, "SUBSCRIPTION_FENCED", "cursor storage requires restart");
        }
    }

    private final ReleaseService releases;
    private final ObservationStore store;
    private final ContextCatalog catalog;
    private final Clock clock;
    private final Boundary boundary;
    private final Metrics metrics;
    private final WaitSignals signals;
    private final ReentrantLock registry = new ReentrantLock();
    private final Map<SubscriberKey, Cell> subscriptions = new ConcurrentHashMap<>();
    private IOException registryFenced;

    public ObservationService(ReleaseService releases, ObservationStore store, ContextCatalog catalog,
                              Clock clock, Boundary boundary, Metrics metrics) throws IOException {
        this.releases = releases;
        this.store = store;
        this.catalog = catalog;
        this.clock = clock;
        this.boundary = boundary;
        this.metrics = metrics;
        this.signals = new WaitSignals(metrics);
        for (SubscriptionState state : store.load(MAX_SUBSCRIPTIONS)) {
            restore(state);
        }
        releases.onActivation(signals::signal);
    }

    private void restore(SubscriptionState state) throws IOException {
        try {
            catalog.require(state.context());
            if (state.origin() != null) releases.effective(state.context(), state.origin());
            if (state.cursor() != null) checkedDocument(state.context(), state.cursor().applied());
            if (state.pending() != null) checkedDocument(state.context(), state.pending());
            if (subscriptions.putIfAbsent(state.subscriber(), new Cell(state)) != null) {
                throw new IOException("duplicate subscription");
            }
        } catch (Problem error) {
            throw new IOException("subscription references an unavailable document " + state.subscriber().id(), error);
        }
    }

    public SubscriptionState register(SubscriberKey subscriber, ContextKey context) throws IOException {
        return register(subscriber, context, SubscriptionMode.COALESCE, null);
    }

    public SubscriptionState catchUp(SubscriberKey subscriber, ContextKey context, long origin) throws IOException {
        if (origin < 0) throw new IllegalArgumentException("negative catch-up origin");
        return register(subscriber, context, SubscriptionMode.CATCH_UP, origin);
    }

    /**
     * Registers a subscription. A catch-up subscription records the known revision it starts after;
     * that revision must already exist in the tenant's history. Re-registering with identical mode
     * and origin is idempotent.
     */
    public SubscriptionState register(SubscriberKey subscriber, ContextKey context, SubscriptionMode mode, Long origin)
            throws IOException {
        if (!subscriber.tenant().equals(context.tenant())) throw new IllegalArgumentException("tenant context mismatch");
        catalog.require(context);
        validateMode(mode, origin);
        registry.lock();
        try {
            Cell existing = subscriptions.get(subscriber);
            if (existing != null) {
                SubscriptionState current = state(subscriber);
                if (!current.context().equals(context)) {
                    throw Problem.conflict("CONTEXT_CONFLICT", "subscriber is already bound to a different context");
                }
                if (current.mode() != mode || !java.util.Objects.equals(current.origin(), origin)) {
                    throw Problem.conflict("MODE_CONFLICT", "subscriber is already bound to a different delivery mode");
                }
                return current;
            }
            if (registryFenced != null) {
                throw new Problem(503, "REGISTRY_FENCED", "subscription registration requires restart");
            }
            if (subscriptions.size() >= MAX_SUBSCRIPTIONS) {
                throw new Problem(507, "SUBSCRIPTION_LIMIT", "subscription registry is full");
            }
            if (origin != null) releases.effective(context, origin);
            var state = mode == SubscriptionMode.CATCH_UP
                    ? SubscriptionState.catchingUp(subscriber, context, origin)
                    : SubscriptionState.coalescing(subscriber, context);
            try {
                store.write(state, ObservationStore.Change.REGISTER);
            } catch (IOException failure) {
                registryFenced = failure;
                throw failure;
            }
            subscriptions.put(subscriber, new Cell(state));
            return state;
        } finally {
            registry.unlock();
        }
    }

    private static void validateMode(SubscriptionMode mode, Long origin) {
        if (mode == SubscriptionMode.CATCH_UP && origin == null) {
            throw new IllegalArgumentException("catch-up subscription requires an origin revision");
        }
        if (mode != SubscriptionMode.CATCH_UP && origin != null) {
            throw new IllegalArgumentException("only catch-up subscriptions accept an origin revision");
        }
    }

    public SubscriptionState state(SubscriberKey key) {
        Cell cell = require(key);
        cell.lock.lock();
        try {
            cell.healthy();
            return cell.state;
        } finally {
            cell.lock.unlock();
        }
    }

    public Optional<Delivery> poll(SubscriberKey key, long waitMs) throws IOException, InterruptedException {
        Cell cell = require(key);
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
        while (true) {
            long version = signals.generation(key.tenant());
            Delivery result = next(cell);
            if (result != null) return Optional.of(result);
            long remaining = end - System.nanoTime();
            if (remaining <= 0) {
                metrics.increment(Metrics.Count.EMPTY_POLLS);
                return Optional.empty();
            }
            boundary.at(Boundary.Point.POLL_BEFORE_WAIT);
            remaining = end - System.nanoTime();
            if (remaining > 0) signals.await(key.tenant(), version, remaining);
        }
    }

    private Delivery next(Cell cell) throws IOException {
        cell.lock.lock();
        try {
            cell.healthy();
            SubscriptionState state = cell.state;
            if (state.pending() != null) {
                return new Delivery(state.pending(), checkedDocument(state.context(), state.pending()));
            }
            if (state.mode() == SubscriptionMode.CATCH_UP) return catchUpNext(cell, state);
            long head = releases.head(state.context().tenant());
            if (state.cursor() != null && state.cursor().applied().revision() == head) return null;
            EffectiveDocument document = releases.effective(state.context(), head);
            if (state.cursor() != null && state.cursor().applied().digest().equals(document.digest())) return null;
            return issue(cell, state, document);
        } finally {
            cell.lock.unlock();
        }
    }

    /**
     * Walks the tenant's activations in order and offers the first effective document that differs
     * from the last one the client is known to hold. Revision numbers are never advanced by scans
     * over unchanged revisions: an offer always names the activation where the change happened, so
     * confirming it moves the durable applied cursor to that revision only. Because the effective
     * digest covers origins and mask flags, a same-value change of winning source still differs and
     * is delivered, and a change followed by a revocation is delivered as two separate offers.
     */
    private Delivery catchUpNext(Cell cell, SubscriptionState state) throws IOException {
        ContextKey context = state.context();
        long head = releases.head(context.tenant());
        long origin = state.origin();
        long baseline;
        String baselineDigest;
        if (state.cursor() == null) {
            baseline = origin;
            baselineDigest = releases.effective(context, origin).digest();
        } else {
            baseline = state.cursor().applied().revision();
            baselineDigest = state.cursor().applied().digest();
        }
        if (baseline >= head) return null;
        long scanStart = baseline;
        boolean resuming = cell.scannedBaseline != null && cell.scannedBaseline == scanStart
                && cell.scannedThrough <= head && baselineDigest.equals(cell.scannedDigest);
        if (resuming) baseline = Math.max(baseline, cell.scannedThrough);
        for (long revision = baseline + 1; revision <= head; revision++) {
            EffectiveDocument candidate = releases.effective(context, revision);
            if (!candidate.digest().equals(baselineDigest)) {
                cell.scannedBaseline = null;
                cell.scannedThrough = -1;
                cell.scannedDigest = null;
                return issue(cell, state, candidate);
            }
        }
        // Every revision in (scanStart, head] resolves to the same digest as the baseline.
        cell.scannedBaseline = scanStart;
        cell.scannedThrough = Math.max(resuming ? cell.scannedThrough : scanStart, head);
        cell.scannedDigest = baselineDigest;
        return null;
    }

    private Delivery issue(Cell cell, SubscriptionState state, EffectiveDocument document) throws IOException {
        if (state.sequence() == Long.MAX_VALUE) {
            throw new Problem(507, "OFFER_LIMIT", "subscription sequence exhausted");
        }
        Offer offer = Offer.issue(state.subscriber(), state.sequence() + 1L, document.revision(),
                document.digest(), Math.max(0, clock.millis()));
        persist(cell, state.offer(offer), ObservationStore.Change.OFFER);
        metrics.increment(Metrics.Count.OFFERS);
        boundary.at(Boundary.Point.OFFER_AFTER_DURABLE);
        return new Delivery(offer, document);
    }

    private EffectiveDocument checkedDocument(ContextKey context, Offer offer) throws IOException {
        EffectiveDocument result = releases.effective(context, offer.revision());
        if (!offer.digest().equals(result.digest())) {
            throw new IOException("subscription digest disagrees with stored revision " + offer.revision());
        }
        return result;
    }

    public Acknowledged ack(SubscriberKey key, String token, String digest) throws IOException {
        Names.digest(token);
        Names.digest(digest);
        Cell cell = require(key);
        cell.lock.lock();
        try {
            cell.healthy();
            SubscriptionState state = cell.state;
            if (state.cursor() != null && state.cursor().applied().token().equals(token)) {
                requireDigest(state.cursor().applied(), digest);
                return new Acknowledged(state.cursor(), true);
            }
            if (state.pending() == null || !state.pending().token().equals(token)) {
                throw Problem.conflict("STALE_OFFER", "token is neither pending nor the latest applied offer");
            }
            requireDigest(state.pending(), digest);
            SubscriptionState applied = state.apply(clock.millis());
            persist(cell, applied, ObservationStore.Change.ACK);
            metrics.increment(Metrics.Count.ACKS);
            return new Acknowledged(applied.cursor(), false);
        } finally {
            cell.lock.unlock();
        }
    }

    private static void requireDigest(Offer offer, String digest) {
        if (!offer.digest().equals(digest)) {
            throw Problem.conflict("DIGEST_CONFLICT", "applied digest does not match offer");
        }
    }

    private void persist(Cell cell, SubscriptionState state, ObservationStore.Change change) throws IOException {
        try {
            store.write(state, change);
            cell.state = state;
        } catch (IOException failure) {
            cell.fenced = failure;
            throw failure;
        }
    }

    private Cell require(SubscriberKey key) {
        catalog.contexts(key.tenant());
        Cell cell = subscriptions.get(key);
        if (cell == null) throw Problem.missing("UNKNOWN_SUBSCRIPTION", "subscriber is not registered");
        return cell;
    }
}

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
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

public final class ObservationService {
    private static final int MAX_SUBSCRIPTIONS = 8192;

    public record Delivery(Offer offer, EffectiveDocument document, DocumentDelta delta) {
        public Delivery {
            if (delta == null) {
                Objects.requireNonNull(document, "full delivery requires a document");
            } else {
                if (document != null) throw new IllegalArgumentException("delta delivery carries no full document");
                if (!delta.targetDigest().equals(offer.digest())
                        || delta.targetRevision() != offer.revision()) {
                    throw new IllegalArgumentException("delta target does not match offer");
                }
            }
        }

        public boolean deltaEncoded() {
            return delta != null;
        }

        public Map<String, Object> json() {
            return delta == null
                    ? Json.object("offer", offer.json(), "representation", "FULL",
                            "effective", document.json())
                    : Json.object("offer", offer.json(), "representation", "DELTA", "delta", delta.json());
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
        if (!subscriber.tenant().equals(context.tenant())) throw new IllegalArgumentException("tenant context mismatch");
        catalog.require(context);
        registry.lock();
        try {
            Cell existing = subscriptions.get(subscriber);
            if (existing != null) {
                SubscriptionState current = state(subscriber);
                if (!current.context().equals(context)) {
                    throw Problem.conflict("CONTEXT_CONFLICT", "subscriber is already bound to a different context");
                }
                return current;
            }
            if (registryFenced != null) {
                throw new Problem(503, "REGISTRY_FENCED", "subscription registration requires restart");
            }
            if (subscriptions.size() >= MAX_SUBSCRIPTIONS) {
                throw new Problem(507, "SUBSCRIPTION_LIMIT", "subscription registry is full");
            }
            var state = new SubscriptionState(subscriber, context, null, null);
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

    public Optional<Delivery> poll(SubscriberKey key, long waitMs, boolean delta)
            throws IOException, InterruptedException {
        Cell cell = require(key);
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
        while (true) {
            long version = signals.generation(key.tenant());
            Delivery result = next(cell, delta);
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

    /**
     * Re-fetches the current logical offer. A pending offer is always returned with its original
     * token; otherwise the current head becomes the offered target. A delta-capable client receives
     * a DELTA representation against its confirmed baseline whenever one exists, and a FULL
     * representation (same token, same target) when the baseline is unavailable, so recovery still
     * ends in a single acknowledgement of the target.
     */
    public Delivery fetch(SubscriberKey key, boolean delta) throws IOException {
        Cell cell = require(key);
        cell.lock.lock();
        try {
            cell.healthy();
            SubscriptionState state = cell.state;
            if (state.pending() != null) return deliver(cell, state.pending(), delta);
            long head = releases.head(state.context().tenant());
            if (state.cursor() != null) {
                EffectiveDocument current = releases.effective(state.context(), head);
                if (state.cursor().applied().revision() == head
                        || state.cursor().applied().digest().equals(current.digest())) {
                    // The confirmed cursor is already current: re-present it as a full delivery so
                    // a client that lost its local snapshot can rebuild without a new offer or ACK.
                    return new Delivery(state.cursor().applied(), current, null);
                }
            }
            return Objects.requireNonNull(next(cell, delta));
        } finally {
            cell.lock.unlock();
        }
    }

    private Delivery next(Cell cell, boolean delta) throws IOException {
        cell.lock.lock();
        try {
            cell.healthy();
            SubscriptionState state = cell.state;
            if (state.pending() != null) {
                return deliver(cell, state.pending(), delta);
            }
            long head = releases.head(state.context().tenant());
            if (state.cursor() != null && state.cursor().applied().revision() == head) return null;
            EffectiveDocument document = releases.effective(state.context(), head);
            if (state.cursor() != null && state.cursor().applied().digest().equals(document.digest())) return null;
            if (state.sequence() == Long.MAX_VALUE) {
                throw new Problem(507, "OFFER_LIMIT", "subscription sequence exhausted");
            }
            Offer offer = Offer.issue(state.subscriber(), state.sequence() + 1L, document.revision(),
                    document.digest(), Math.max(0, clock.millis()));
            persist(cell, state.offer(offer), ObservationStore.Change.OFFER);
            metrics.increment(Metrics.Count.OFFERS);
            boundary.at(Boundary.Point.OFFER_AFTER_DURABLE);
            return deliver(cell, offer, delta);
        } finally {
            cell.lock.unlock();
        }
    }

    private Delivery deliver(Cell cell, Offer offer, boolean delta) throws IOException {
        if (offer == null) return null;
        EffectiveDocument target = checkedDocument(cell.state.context(), offer);
        if (!delta) return new Delivery(offer, target, null);
        EffectiveDocument baseline = baseline(cell.state);
        if (baseline == null) {
            metrics.increment(Metrics.Count.DELTA_FALLBACKS);
            return new Delivery(offer, target, null);
        }
        try {
            DocumentDelta difference = DocumentDelta.between(baseline, target);
            difference.requireMatches(offer, baseline, target);
            metrics.increment(Metrics.Count.DELTA_DELIVERIES);
            return new Delivery(offer, null, difference);
        } catch (IllegalArgumentException mismatch) {
            metrics.increment(Metrics.Count.DELTA_FALLBACKS);
            return new Delivery(offer, target, null);
        }
    }

    private EffectiveDocument baseline(SubscriptionState state) throws IOException {
        if (state.cursor() == null) return null;
        Offer applied = state.cursor().applied();
        if (applied.revision() >= state.pendingTargetRevision()) return null;
        EffectiveDocument baseline = checkedDocument(state.context(), applied);
        if (!baseline.digest().equals(applied.digest())) return null;
        return baseline;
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

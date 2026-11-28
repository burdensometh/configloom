package configloom.observe;

import configloom.catalog.ContextKey;
import configloom.Json;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public record SubscriptionState(SubscriberKey subscriber, ContextKey context, ObservedCursor cursor, Offer pending,
                                List<RebindReceipt> rebinds) {
    /** Bounded switch history; reaching the bound rejects further switches. */
    public static final int MAX_REBINDS = 16;

    public SubscriptionState {
        if (subscriber == null || context == null || !subscriber.tenant().equals(context.tenant())) {
            throw new IllegalArgumentException("subscription identity does not match context");
        }
        if (cursor != null) cursor.applied().verify(subscriber);
        if (pending != null) pending.verify(subscriber);
        rebinds = rebinds == null ? List.of() : List.copyOf(rebinds);
        if (rebinds.size() > MAX_REBINDS) throw new IllegalArgumentException("too many recorded binding switches");
        long watermark = 0;
        ContextKey previous = null;
        for (RebindReceipt receipt : rebinds) {
            receipt.verify(subscriber);
            if (previous != null && !previous.equals(receipt.from())) {
                throw new IllegalArgumentException("binding switch history is not contiguous");
            }
            if (receipt.sequence() < watermark) {
                throw new IllegalArgumentException("binding switch sequence moves backwards");
            }
            watermark = receipt.sequence();
            previous = receipt.to();
        }
        if (previous != null && !previous.equals(context)) {
            throw new IllegalArgumentException("subscription context does not match last binding switch");
        }
        // Sequences are never reused across a switch: every offer minted after a
        // rebind sorts above every token that existed under an earlier binding.
        if (cursor != null && cursor.applied().sequence() <= watermark) {
            throw new IllegalArgumentException("observed cursor predates the current binding");
        }
        if (pending != null) {
            long expected = cursor == null ? watermark + 1 : cursor.applied().sequence() + 1;
            if (pending.sequence() != expected) {
                throw new IllegalArgumentException("offer does not follow observed cursor");
            }
            if (cursor != null && (pending.revision() <= cursor.applied().revision()
                    || pending.digest().equals(cursor.applied().digest()))) {
                throw new IllegalArgumentException("offer does not advance observed cursor");
            }
        }
    }

    public SubscriptionState(SubscriberKey subscriber, ContextKey context, ObservedCursor cursor, Offer pending) {
        this(subscriber, context, cursor, pending, List.of());
    }

    public long sequence() {
        long value = cursor == null ? 0 : cursor.applied().sequence();
        if (pending != null) value = Math.max(value, pending.sequence());
        for (RebindReceipt receipt : rebinds) value = Math.max(value, receipt.sequence());
        return value;
    }

    public SubscriptionState offer(Offer value) {
        if (pending != null) throw new IllegalStateException("offer already exists");
        return new SubscriptionState(subscriber, context, cursor, value, rebinds);
    }

    public SubscriptionState apply(long now) {
        if (pending == null) throw new IllegalStateException("no offer to apply");
        return new SubscriptionState(subscriber, context, new ObservedCursor(pending, Math.max(now, pending.atMs())),
                null, rebinds);
    }

    /**
     * Switches the binding and discards the pending offer in one new state. The
     * caller persists exactly this value, so a crash yields either the complete
     * old binding or the complete new binding.
     */
    public SubscriptionState rebind(RebindReceipt receipt) {
        if (!receipt.from().equals(context)) throw new IllegalArgumentException("switch is not from the current context");
        // Receipts are retained rather than evicted: dropping one would let the
        // same request key be replayed as a fresh switch instead of returning
        // the original result.
        if (rebinds.size() >= MAX_REBINDS) throw new IllegalStateException("binding switch history is full");
        var history = new ArrayList<>(rebinds);
        history.add(receipt);
        return new SubscriptionState(subscriber, receipt.to(), null, null, history);
    }

    public RebindReceipt rebindReceipt(String requestKey) {
        for (RebindReceipt receipt : rebinds) {
            if (receipt.requestKey().equals(requestKey)) return receipt;
        }
        return null;
    }

    /**
     * Reconstructs the binding exactly as the completed switch left it: the new
     * context with no cursor and no pending offer. Replaying a request key
     * therefore returns that original result even if the subscriber has switched
     * again afterwards.
     */
    public SubscriptionState after(RebindReceipt receipt) {
        if (!rebinds.contains(receipt)) throw new IllegalArgumentException("switch is not in this history");
        var history = rebinds.subList(0, rebinds.indexOf(receipt) + 1);
        return new SubscriptionState(subscriber, receipt.to(), null, null, history);
    }

    public Map<String, Object> json() {
        var result = new java.util.LinkedHashMap<String, Object>();
        result.put("version", 1);
        result.put("id", subscriber.id());
        result.put("context", context.json());
        result.put("cursor", cursor == null ? null : cursor.json());
        result.put("pending", pending == null ? null : pending.json());
        // Omitted while the subscriber never moved, keeping the frozen v1 cursor
        // records byte-identical.
        if (!rebinds.isEmpty()) result.put("rebinds", rebinds.stream().map(RebindReceipt::json).toList());
        return Json.map(result);
    }

    public static SubscriptionState parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "version", "id", "context", "cursor", "pending", "rebinds");
        if (Json.integer(data.get("version")) != 1) throw new IllegalArgumentException("unsupported subscription format");
        var context = ContextKey.parse(data.get("context"));
        var key = new SubscriberKey(context.tenant(), Json.string(data.get("id")));
        var rebinds = data.get("rebinds") == null ? List.<RebindReceipt>of() : Json.array(data.get("rebinds")).stream()
                .map(RebindReceipt::parse).toList();
        return new SubscriptionState(key, context,
                data.get("cursor") == null ? null : ObservedCursor.parse(data.get("cursor")),
                data.get("pending") == null ? null : Offer.parse(data.get("pending")), rebinds);
    }
}

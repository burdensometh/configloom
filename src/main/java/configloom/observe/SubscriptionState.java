package configloom.observe;

import configloom.catalog.ContextKey;
import configloom.Json;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Persisted subscription state. A coalescing subscription always offers the current head document
 * and lets intermediate activations collapse. A catch-up subscription records the known revision it
 * starts after ({@code origin}) and offers each subsequent effective document change in activation
 * order. The two catch-up fields are only present in the stored record for catch-up subscriptions,
 * so existing coalescing records keep their original v1 shape.
 */
public record SubscriptionState(SubscriberKey subscriber, ContextKey context, SubscriptionMode mode,
                                Long origin, ObservedCursor cursor, Offer pending) {
    public SubscriptionState {
        if (subscriber == null || context == null || !subscriber.tenant().equals(context.tenant())) {
            throw new IllegalArgumentException("subscription identity does not match context");
        }
        if (mode == null) throw new IllegalArgumentException("subscription mode is required");
        if ((mode == SubscriptionMode.COALESCE) != (origin == null)) {
            throw new IllegalArgumentException("only catch-up subscriptions record an origin revision");
        }
        if (origin != null && origin < 0) throw new IllegalArgumentException("negative catch-up origin");
        if (cursor != null) cursor.applied().verify(subscriber);
        if (pending != null) {
            pending.verify(subscriber);
            if (cursor == null ? pending.sequence() != 1
                    : pending.sequence() - 1 != cursor.applied().sequence()
                        || pending.revision() <= cursor.applied().revision()
                        || pending.digest().equals(cursor.applied().digest())) {
                throw new IllegalArgumentException("offer does not follow observed cursor");
            }
        }
    }

    /** Source-compatible constructor for the original coalescing-only state. */
    public SubscriptionState(SubscriberKey subscriber, ContextKey context, ObservedCursor cursor, Offer pending) {
        this(subscriber, context, SubscriptionMode.COALESCE, null, cursor, pending);
    }

    public static SubscriptionState coalescing(SubscriberKey subscriber, ContextKey context) {
        return new SubscriptionState(subscriber, context, SubscriptionMode.COALESCE, null, null, null);
    }

    public static SubscriptionState catchingUp(SubscriberKey subscriber, ContextKey context, long origin) {
        if (origin < 0) throw new IllegalArgumentException("negative catch-up origin");
        return new SubscriptionState(subscriber, context, SubscriptionMode.CATCH_UP, origin, null, null);
    }

    public long sequence() {
        return cursor == null ? 0 : cursor.applied().sequence();
    }

    public SubscriptionState offer(Offer value) {
        if (pending != null) throw new IllegalStateException("offer already exists");
        return new SubscriptionState(subscriber, context, mode, origin, cursor, value);
    }

    public SubscriptionState apply(long now) {
        if (pending == null) throw new IllegalStateException("no offer to apply");
        return new SubscriptionState(subscriber, context, mode, origin,
                new ObservedCursor(pending, Math.max(now, pending.atMs())), null);
    }

    public Map<String, Object> json() {
        var data = new LinkedHashMap<String, Object>();
        data.put("version", 1);
        data.put("id", subscriber.id());
        data.put("context", context.json());
        if (mode == SubscriptionMode.CATCH_UP) {
            data.put("mode", mode.wireName());
            data.put("origin", origin);
        }
        data.put("cursor", cursor == null ? null : cursor.json());
        data.put("pending", pending == null ? null : pending.json());
        return Collections.unmodifiableMap(data);
    }

    public static SubscriptionState parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "version", "id", "context", "mode", "origin", "cursor", "pending");
        if (Json.integer(data.get("version")) != 1) throw new IllegalArgumentException("unsupported subscription format");
        var context = ContextKey.parse(data.get("context"));
        var key = new SubscriberKey(context.tenant(), Json.string(data.get("id")));
        SubscriptionMode mode = data.get("mode") == null
                ? SubscriptionMode.COALESCE
                : SubscriptionMode.parse(Json.string(data.get("mode")));
        Long origin = data.get("origin") == null ? null : Json.integer(data.get("origin"));
        return new SubscriptionState(key, context, mode, origin,
                data.get("cursor") == null ? null : ObservedCursor.parse(data.get("cursor")),
                data.get("pending") == null ? null : Offer.parse(data.get("pending")));
    }
}

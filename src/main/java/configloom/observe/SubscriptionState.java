package configloom.observe;

import configloom.catalog.ContextKey;
import configloom.Json;

import java.util.Map;

public record SubscriptionState(SubscriberKey subscriber, ContextKey context, ObservedCursor cursor, Offer pending) {
    public SubscriptionState {
        if (subscriber == null || context == null || !subscriber.tenant().equals(context.tenant())) {
            throw new IllegalArgumentException("subscription identity does not match context");
        }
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

    public long sequence() {
        return cursor == null ? 0 : cursor.applied().sequence();
    }

    public long pendingTargetRevision() {
        return pending == null ? Long.MAX_VALUE : pending.revision();
    }

    public SubscriptionState offer(Offer value) {
        if (pending != null) throw new IllegalStateException("offer already exists");
        return new SubscriptionState(subscriber, context, cursor, value);
    }

    public SubscriptionState apply(long now) {
        if (pending == null) throw new IllegalStateException("no offer to apply");
        return new SubscriptionState(subscriber, context, new ObservedCursor(pending, Math.max(now, pending.atMs())), null);
    }

    public Map<String, Object> json() {
        return Json.object("version", 1, "id", subscriber.id(), "context", context.json(),
                "cursor", cursor == null ? null : cursor.json(), "pending", pending == null ? null : pending.json());
    }

    public static SubscriptionState parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "version", "id", "context", "cursor", "pending");
        if (Json.integer(data.get("version")) != 1) throw new IllegalArgumentException("unsupported subscription format");
        var context = ContextKey.parse(data.get("context"));
        var key = new SubscriberKey(context.tenant(), Json.string(data.get("id")));
        return new SubscriptionState(key, context,
                data.get("cursor") == null ? null : ObservedCursor.parse(data.get("cursor")),
                data.get("pending") == null ? null : Offer.parse(data.get("pending")));
    }
}

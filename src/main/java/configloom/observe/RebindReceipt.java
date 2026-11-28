package configloom.observe;

import configloom.catalog.ContextKey;
import configloom.catalog.Names;
import configloom.Json;

import java.util.Map;

/**
 * Durable receipt for one explicit binding switch of a subscription.
 *
 * A rebind keeps the subscriber id, so command identity is the subscriber plus
 * the target context. The receipt lives in the same cursor record as the
 * binding itself, which makes the context switch and the discarded pending
 * offer one atomic unit on disk.
 *
 * {@code sequence} is the highest offer sequence observed under the previous
 * binding. New offers continue above it, so a token minted for any earlier
 * binding can never match an offer or cursor of a later binding, even when the
 * tenant revision and document digest are identical.
 */
public record RebindReceipt(String requestKey, String commandDigest, ContextKey from, ContextKey to,
                            long sequence, long atMs) {
    public RebindReceipt {
        Names.id(requestKey, "request key");
        Names.digest(commandDigest);
        if (from == null || to == null || !from.tenant().equals(to.tenant()) || from.equals(to)
                || sequence < 0 || atMs < 0) {
            throw new IllegalArgumentException("invalid rebind receipt");
        }
    }

    public static String fingerprint(SubscriberKey subscriber, ContextKey target) {
        return Json.digest(Json.object("tenant", subscriber.tenant().value(), "id", subscriber.id(),
                "kind", "REBIND", "target", target.json()));
    }

    public static RebindReceipt issue(SubscriberKey subscriber, ContextKey from, ContextKey to, long sequence,
                                      String requestKey, long atMs) {
        return new RebindReceipt(requestKey, fingerprint(subscriber, to), from, to, sequence, atMs);
    }

    public void verify(SubscriberKey subscriber) {
        if (!from.tenant().equals(subscriber.tenant()) || !commandDigest.equals(fingerprint(subscriber, to))) {
            throw new IllegalArgumentException("rebind receipt belongs to another subscriber or target");
        }
    }

    public Map<String, Object> json() {
        return Json.object("requestKey", requestKey, "commandDigest", commandDigest, "from", from.json(),
                "to", to.json(), "sequence", sequence, "atMs", atMs);
    }

    public static RebindReceipt parse(Object value) {
        var fields = Json.map(value);
        Json.fields(fields, "requestKey", "commandDigest", "from", "to", "sequence", "atMs");
        return new RebindReceipt(Json.string(fields.get("requestKey")), Json.string(fields.get("commandDigest")),
                ContextKey.parse(fields.get("from")), ContextKey.parse(fields.get("to")),
                Json.integer(fields.get("sequence")), Json.integer(fields.get("atMs")));
    }
}

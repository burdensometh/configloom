package configloom.observe;

import configloom.catalog.Names;
import configloom.Json;

import java.util.Map;

public record Offer(long sequence, String token, long revision, String digest, long atMs) {
    public Offer {
        if (sequence <= 0 || revision < 0 || atMs < 0) throw new IllegalArgumentException("invalid offer state");
        Names.digest(token);
        Names.digest(digest);
    }

    public static Offer issue(SubscriberKey subscriber, long sequence, long revision, String digest, long atMs) {
        return new Offer(sequence, token(subscriber, sequence, revision, digest), revision, digest, atMs);
    }

    private static String token(SubscriberKey subscriber, long sequence, long revision, String digest) {
        return Json.digest(Json.object("tenant", subscriber.tenant().value(), "id", subscriber.id(),
                "sequence", sequence, "revision", revision, "digest", digest));
    }

    public void verify(SubscriberKey subscriber) {
        if (!token.equals(token(subscriber, sequence, revision, digest))) {
            throw new IllegalArgumentException("offer token belongs to different state");
        }
    }

    public Map<String, Object> json() {
        return Json.object("sequence", sequence, "token", token, "revision", revision, "digest", digest, "atMs", atMs);
    }

    public static Offer parse(Object value) {
        var fields = Json.map(value);
        Json.fields(fields, "sequence", "token", "revision", "digest", "atMs");
        return new Offer(Json.integer(fields.get("sequence")), Json.string(fields.get("token")),
                Json.integer(fields.get("revision")), Json.string(fields.get("digest")), Json.integer(fields.get("atMs")));
    }
}

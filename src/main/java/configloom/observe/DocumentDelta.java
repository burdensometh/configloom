package configloom.observe;

import configloom.Json;
import configloom.Problem;
import configloom.resolve.EffectiveDocument;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Negotiated v2 representation of an effective document relative to a confirmed baseline.
 * A delta carries only changed fields; removals are explicit and each changed entry embeds the
 * complete new field body so that type and origin changes are reconstructable without history.
 */
public record DocumentDelta(String baselineDigest, long baselineRevision, String targetDigest, long targetRevision,
                            List<String> removed, Map<String, Object> changed) {
    public DocumentDelta {
        removed = List.copyOf(removed);
        changed = Json.map(Json.freeze(changed));
    }

    public static DocumentDelta between(EffectiveDocument baseline, EffectiveDocument target) {
        if (!baseline.context().equals(target.context())) {
            throw new IllegalArgumentException("delta requires documents of the same context");
        }
        if (baseline.revision() >= target.revision()) {
            throw new IllegalArgumentException("delta target must follow the baseline revision");
        }
        if (baseline.digest().equals(target.digest())) {
            throw new IllegalArgumentException("delta requires distinct document digests");
        }
        var removed = new ArrayList<String>();
        var changed = new TreeMap<String, Object>();
        baseline.fields().forEach((key, field) -> {
            EffectiveDocument.Field next = target.fields().get(key);
            if (next == null) {
                removed.add(key);
            } else if (!field.json().equals(next.json())) {
                changed.put(key, next.json());
            }
        });
        target.fields().forEach((key, field) -> {
            if (!baseline.fields().containsKey(key)) changed.put(key, field.json());
        });
        return new DocumentDelta(baseline.digest(), baseline.revision(), target.digest(), target.revision(),
                removed, changed);
    }

    public Map<String, Object> json() {
        return Json.object("baselineDigest", baselineDigest, "baselineRevision", baselineRevision,
                "targetDigest", targetDigest, "targetRevision", targetRevision,
                "removed", removed, "changed", changed);
    }

    public static DocumentDelta parse(Object value) {
        var data = Json.map(value);
        Json.fields(data, "baselineDigest", "baselineRevision", "targetDigest", "targetRevision",
                "removed", "changed");
        var removed = Json.array(data.get("removed")).stream().map(Json::string).toList();
        var changed = new TreeMap<String, Object>();
        Json.map(data.get("changed")).forEach((key, body) -> changed.put(key, Json.map(body)));
        return new DocumentDelta(Json.string(data.get("baselineDigest")), Json.integer(data.get("baselineRevision")),
                Json.string(data.get("targetDigest")), Json.integer(data.get("targetRevision")),
                removed, changed);
    }

    /**
     * Rebuilds the canonical target document body from a baseline document body and this delta.
     * Throws a conflict when the supplied baseline is not the negotiated one, or when the rebuilt
     * body does not hash to the target digest, so a half-applied delta can never be acknowledged.
     */
    public Map<String, Object> applyTo(Map<String, Object> baselineBody) {
        var body = Json.map(baselineBody);
        Json.fields(body, "context", "fields");
        var fields = new TreeMap<String, Object>(Json.map(body.get("fields")));
        for (String key : removed) {
            if (fields.remove(key) == null) {
                throw new Problem(409, "BASELINE_MISMATCH", "delta removes a key absent from the baseline");
            }
        }
        for (var entry : changed.entrySet()) {
            fields.put(entry.getKey(), Json.freeze(entry.getValue()));
        }
        var rebuilt = new TreeMap<String, Object>();
        rebuilt.put("context", Json.freeze(body.get("context")));
        rebuilt.put("fields", fields);
        byte[] encoded = Json.bytes(rebuilt);
        if (!Json.digestBytes(encoded).equals(targetDigest)) {
            throw new Problem(409, "DELTA_CONFLICT", "rebuilt document does not match the target digest");
        }
        return Json.map(Json.freeze(rebuilt));
    }

    public void requireMatches(Offer offer, EffectiveDocument baseline, EffectiveDocument target) {
        if (!baselineDigest.equals(baseline.digest()) || baselineRevision != baseline.revision()
                || !targetDigest.equals(offer.digest()) || targetRevision != offer.revision()
                || !targetDigest.equals(target.digest()) || targetRevision != target.revision()) {
            throw new IllegalArgumentException("delta identity does not match the negotiated offer");
        }
        var expected = between(baseline, target);
        if (!Objects.equals(expected.removed, removed) || !Objects.equals(expected.changed, changed)) {
            throw new IllegalArgumentException("delta content does not match document difference");
        }
    }
}

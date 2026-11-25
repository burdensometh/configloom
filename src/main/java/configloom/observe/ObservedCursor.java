package configloom.observe;

import configloom.Json;

import java.util.Map;

public record ObservedCursor(Offer applied, long atMs) {
    public ObservedCursor {
        if (applied == null || atMs < applied.atMs()) throw new IllegalArgumentException("invalid observation receipt");
    }

    public Map<String, Object> json() {
        return Json.object("applied", applied.json(), "atMs", atMs);
    }

    public static ObservedCursor parse(Object value) {
        var data = Json.map(value);
        Json.fields(data, "applied", "atMs");
        return new ObservedCursor(Offer.parse(data.get("applied")), Json.integer(data.get("atMs")));
    }
}

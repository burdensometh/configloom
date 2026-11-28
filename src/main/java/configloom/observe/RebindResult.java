package configloom.observe;

import configloom.Json;

import java.util.Map;

public record RebindResult(SubscriptionState state, RebindReceipt receipt, boolean replayed) {
    public Map<String, Object> json() {
        return Json.object("state", state.json(), "rebind", receipt.json(), "replayed", replayed);
    }
}

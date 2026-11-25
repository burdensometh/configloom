package configloom.release;

import configloom.catalog.Names;
import configloom.Json;

import java.util.Map;

public record CommandReceipt(String requestKey, String commandDigest, Activation activation) {
    public CommandReceipt {
        Names.id(requestKey, "request key");
        Names.digest(commandDigest);
        if (activation == null) throw new IllegalArgumentException("receipt requires activation");
        String expected = fingerprint(activation.tenant().value(), activation.kind(), activation.parent(),
                activation.draftId(), activation.targetRevision());
        if (!commandDigest.equals(expected)) throw new IllegalArgumentException("receipt command digest mismatch");
    }

    public static String fingerprint(String tenant, Activation.Kind kind, long expectedHead, String draft, Long target) {
        return Json.digest(Json.object("tenant", tenant, "kind", kind.name(), "expectedHead", expectedHead,
                "draft", draft, "target", target));
    }

    public Map<String, Object> json(boolean replayed) {
        return Json.object("requestKey", requestKey, "commandDigest", commandDigest,
                "activation", activation.json(), "replayed", replayed);
    }

    public Map<String, Object> stored() {
        return Json.object("requestKey", requestKey, "commandDigest", commandDigest, "activation", activation.json());
    }

    public static CommandReceipt parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "requestKey", "commandDigest", "activation");
        return new CommandReceipt(Json.string(data.get("requestKey")), Json.string(data.get("commandDigest")),
                Activation.parse(data.get("activation")));
    }
}

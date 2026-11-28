package configloom.contract;

import configloom.Json;
import configloom.catalog.Names;

import java.util.Map;

/** Identifies the exact contract version that adjudicated a successful activation. */
public record ContractRef(long version, String digest) {
    public ContractRef {
        if (version < 1) throw new IllegalArgumentException("invalid contract version");
        Names.digest(digest);
    }

    public Map<String, Object> json() {
        return Json.object("version", version, "digest", digest);
    }

    public static ContractRef parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "version", "digest");
        return new ContractRef(Json.integer(data.get("version")), Json.string(data.get("digest")));
    }
}

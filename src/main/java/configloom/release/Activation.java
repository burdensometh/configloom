package configloom.release;

import configloom.catalog.Names;
import configloom.catalog.TenantKey;
import configloom.Json;
import configloom.contract.ContractRef;

import java.util.Map;

public record Activation(TenantKey tenant, long revision, long parent, Kind kind, Long targetRevision,
                         String draftId, String material, ContractRef contract, long atMs) {
    public enum Kind { PUBLISH, REVOKE }

    public Activation {
        if (tenant == null || kind == null || revision < 1 || revision - 1 != parent || parent < 0 || atMs < 0) {
            throw new IllegalArgumentException("invalid activation sequence");
        }
        Names.digest(material);
        if (kind == Kind.PUBLISH) {
            Names.digest(draftId);
            if (targetRevision != null) throw new IllegalArgumentException("publish has no revoke target");
        } else if (draftId != null || targetRevision == null || targetRevision < 0 || targetRevision > parent) {
            throw new IllegalArgumentException("invalid revoke target");
        }
    }

    public Map<String, Object> json() {
        return Json.object("tenant", tenant.value(), "revision", revision, "parent", parent, "kind", kind.name(),
                "target", targetRevision, "draft", draftId, "material", material,
                "contract", contract == null ? null : contract.json(), "atMs", atMs);
    }

    public static Activation parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "tenant", "revision", "parent", "kind", "target", "draft", "material", "contract", "atMs");
        return new Activation(new TenantKey(Json.string(data.get("tenant"))), Json.integer(data.get("revision")),
                Json.integer(data.get("parent")), Kind.valueOf(Json.string(data.get("kind"))),
                data.get("target") == null ? null : Json.integer(data.get("target")),
                data.get("draft") == null ? null : Json.string(data.get("draft")),
                Json.string(data.get("material")),
                data.get("contract") == null ? null : ContractRef.parse(data.get("contract")),
                Json.integer(data.get("atMs")));
    }
}

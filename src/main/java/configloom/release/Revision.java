package configloom.release;

import configloom.catalog.LayerSet;
import configloom.catalog.TenantKey;
import configloom.Json;

import java.util.Map;

public record Revision(LayerSet material, CommandReceipt receipt) {
    public Revision {
        if (material == null) throw new IllegalArgumentException("revision requires material");
        if (receipt != null) {
            var activation = receipt.activation();
            if (!material.tenant().equals(activation.tenant()) || !material.digest().equals(activation.material())) {
                throw new IllegalArgumentException("revision material does not match its activation");
            }
        }
    }

    public TenantKey tenant() {
        return material.tenant();
    }

    public long number() {
        return receipt == null ? 0 : receipt.activation().revision();
    }

    public Map<String, Object> json() {
        if (receipt == null) throw new IllegalStateException("synthetic revision zero is not persisted");
        return Json.object("version", 1, "material", material.stored(), "receipt", receipt.stored());
    }

    public static Revision parse(Object input) {
        var data = Json.map(input);
        Json.fields(data, "version", "material", "receipt");
        if (Json.integer(data.get("version")) != 1) throw new IllegalArgumentException("unsupported revision version");
        return new Revision(LayerSet.parse(data.get("material")), CommandReceipt.parse(data.get("receipt")));
    }
}

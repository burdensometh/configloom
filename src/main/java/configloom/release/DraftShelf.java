package configloom.release;

import configloom.catalog.DraftPatch;
import configloom.catalog.Names;
import configloom.catalog.TenantKey;
import configloom.Json;
import configloom.Problem;

import java.util.LinkedHashMap;

final class DraftShelf {
    private static final int MAX_DRAFTS = 1024;
    private static final int MAX_BYTES = 16 * 1024 * 1024;
    private record Key(TenantKey tenant, String id) {}
    private record Entry(DraftPatch draft, int size) {}

    private final LinkedHashMap<Key, Entry> drafts = new LinkedHashMap<>(16, 0.75f, true);
    private int used;

    void save(DraftPatch draft) {
        Key key = new Key(draft.tenant(), draft.id());
        if (drafts.get(key) != null) return;
        int size = Json.bytes(draft.json()).length;
        if (size > MAX_BYTES) throw new Problem(413, "DRAFT_LIMIT", "draft too large for staging");
        while (!drafts.isEmpty() && (used + size > MAX_BYTES || drafts.size() >= MAX_DRAFTS)) {
            used -= drafts.pollFirstEntry().getValue().size();
        }
        drafts.put(key, new Entry(draft, size));
        used += size;
    }

    DraftPatch require(TenantKey tenant, String id) {
        Entry entry = drafts.get(new Key(tenant, Names.digest(id)));
        if (entry == null) throw Problem.missing("UNKNOWN_DRAFT", "draft is not available in this tenant");
        return entry.draft();
    }
}

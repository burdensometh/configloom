package configloom.release;

import configloom.catalog.LayerSet;
import configloom.catalog.TenantKey;
import configloom.Problem;

import java.io.IOException;
import java.util.HashMap;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantLock;

final class TenantHistory {
    private final NavigableMap<Long, Revision> revisions = new TreeMap<>();
    private final HashMap<String, CommandReceipt> receipts = new HashMap<>();
    /**
     * Guards this tenant's head, receipts and material. One lock per tenant lets unrelated tenants
     * validate and reach the shared journal concurrently, which is what makes group commit
     * effective, while same-tenant commands still compare-and-swap one at a time.
     */
    private final ReentrantLock lock = new ReentrantLock();

    TenantHistory(TenantKey tenant) {
        revisions.put(0L, new Revision(LayerSet.empty(tenant), null));
    }

    ReentrantLock lock() {
        return lock;
    }

    Revision head() {
        return revisions.lastEntry().getValue();
    }

    Revision require(long number) {
        Revision revision = revisions.get(number);
        if (revision == null) throw Problem.missing("UNKNOWN_REVISION", "revision is unknown within tenant");
        return revision;
    }

    CommandReceipt receipt(String requestKey) {
        return receipts.get(requestKey);
    }

    void install(Revision revision) throws IOException {
        Activation activation = revision.receipt().activation();
        if (activation.parent() != head().number()) throw new IOException("noncontiguous tenant activation history");
        if (activation.kind() == Activation.Kind.REVOKE) {
            Revision target = revisions.get(activation.targetRevision());
            if (target == null || !target.material().digest().equals(activation.material())) {
                throw new IOException("revoke material differs from recorded target");
            }
        }
        String key = revision.receipt().requestKey();
        if (receipts.containsKey(key)) throw new IOException("duplicate tenant command receipt in journal");
        revisions.put(revision.number(), revision);
        receipts.put(key, revision.receipt());
    }

    java.util.List<Activation> history(long from, int limit) {
        return revisions.tailMap(Math.max(1, from), true).values().stream().limit(limit)
                .map(revision -> revision.receipt().activation()).toList();
    }
}

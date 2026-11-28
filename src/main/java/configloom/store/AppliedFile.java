package configloom.store;

import configloom.catalog.ContextKey;
import configloom.Json;
import configloom.observe.Offer;
import configloom.observe.SubscriberKey;
import configloom.transport.ConfigClient;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public final class AppliedFile {
    public record Applied(Offer offer, ConfigClient.Document document) {}
    private static final int MAX_BYTES = 12 * 1024 * 1024;

    private final Path path;
    private final SubscriberKey key;
    private final ContextKey context;

    public AppliedFile(Path path, SubscriberKey key, ContextKey context) {
        if (!key.tenant().equals(context.tenant())) throw new IllegalArgumentException("context belongs to another tenant");
        this.path = path.toAbsolutePath().normalize();
        this.key = key;
        this.context = context;
    }

    public Applied read() throws IOException {
        if (!Files.exists(path)) return null;
        if (Files.size(path) > MAX_BYTES) throw new IOException("application snapshot exceeds file size limit");
        try {
            var record = Json.map(FilesV1.parseCanonical(Files.readAllBytes(path)));
            Json.fields(record, "version", "id", "offer", "document");
            if (Json.integer(record.get("version")) != 1 || !key.id().equals(record.get("id"))) {
                throw new IllegalArgumentException("application snapshot belongs to another subscriber");
            }
            Offer offer = Offer.parse(record.get("offer"));
            var value = ConfigClient.Document.parse(record.get("document"));
            verify(offer, value);
            return new Applied(offer, value);
        } catch (IllegalArgumentException malformed) {
            throw new IOException("invalid application snapshot " + path, malformed);
        }
    }

    // The application owns this path and serializes writes through this instance.
    public synchronized boolean apply(ConfigClient.Delivery incoming) throws IOException {
        verify(incoming.offer(), incoming.document());
        Applied previous;
        try {
            previous = read();
        } catch (IOException corrupted) {
            // The local baseline is torn or inconsistent: a strictly newer full recovery may replace it.
            Files.deleteIfExists(path);
            previous = null;
        }
        if (previous != null) {
            if (previous.offer().equals(incoming.offer())) return false;
            if (previous.offer().sequence() >= incoming.offer().sequence()
                    || previous.offer().revision() >= incoming.offer().revision()) {
                throw new IOException("refusing to replace application snapshot with an older offer");
            }
        }
        byte[] next = Json.bytes(Json.object("version", 1, "id", key.id(),
                "offer", incoming.offer().json(), "document", incoming.document().json()));
        if (next.length > MAX_BYTES) throw new IOException("application snapshot exceeds file size limit");
        FilesV1.directory(path.getParent());
        FilesV1.replace(path, next, () -> {});
        return true;
    }

    private void verify(Offer offer, ConfigClient.Document document) {
        offer.verify(key);
        if (!document.context().equals(context) || offer.revision() != document.revision()
                || !offer.digest().equals(document.digest())) {
            throw new IllegalArgumentException("application snapshot offer identity mismatch");
        }
    }
}

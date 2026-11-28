package configloom.transport;

import configloom.catalog.ContextKey;
import configloom.catalog.Names;
import configloom.catalog.TenantKey;
import configloom.Json;
import configloom.observe.DocumentDelta;
import configloom.observe.Offer;
import configloom.observe.ObservedCursor;
import configloom.observe.SubscriberKey;
import configloom.observe.SubscriptionState;
import configloom.release.Activation;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public final class ConfigClient implements AutoCloseable {
    private static final int MAX_RESPONSE = 12 * 1024 * 1024;

    public static final class Rejected extends IOException {
        private final int status;
        private final String code;
        private final Object detail;

        Rejected(int status, Map<String, Object> body) {
            super(Json.string(body.get("message")));
            this.status = status;
            this.code = Json.string(body.get("code"));
            this.detail = body.get("detail");
        }

        public int status() {
            return status;
        }

        public String code() {
            return code;
        }

        public Object detail() {
            return detail;
        }
    }

    public record Published(Activation activation, String requestKey, boolean replayed) {}

    public record Document(long revision, String digest, Map<String, Object> body) {
        public Document {
            if (revision < 0) throw new IllegalArgumentException("negative document revision");
            Names.digest(digest);
            body = Json.map(Json.freeze(body));
            if (!Json.digest(body).equals(digest)) throw new IllegalArgumentException("document digest mismatch");
            ContextKey.parse(body.get("context"));
            Json.map(body.get("fields"));
        }

        public ContextKey context() {
            return ContextKey.parse(body.get("context"));
        }

        public Map<String, Object> fields() {
            return Json.map(body.get("fields"));
        }

        public Map<String, Object> json() {
            return Json.object("revision", revision, "digest", digest, "document", body);
        }

        public static Document parse(Object value) {
            var data = Json.map(value);
            return new Document(Json.integer(data.get("revision")), Json.string(data.get("digest")),
                    Json.map(data.get("document")));
        }
    }

    public record Effective(long revision, String digest, Optional<Document> document) {}
    public record Delivery(Offer offer, Document document) {}

    /**
     * A v2 negotiated delivery. {@code delta} is present when the server encoded the change against
     * the confirmed baseline; {@code document} is present on the first offer or whenever the server
     * had to fall back to a full representation. Exactly one is non-empty and the offer identity is
     * identical in both cases, so acknowledgement only ever targets the same logical offer once.
     */
    public record DeltaDelivery(Offer offer, Optional<DocumentDelta> delta, Optional<Document> document) {
        public DeltaDelivery {
            if (delta.isEmpty() == document.isEmpty()) {
                throw new IllegalArgumentException("delivery must contain exactly one representation");
            }
        }

        public boolean deltaEncoded() {
            return delta.isPresent();
        }

        /** Rebuilds the target full document, verifying the negotiated target digest. */
        public Document reconstruct(Document baseline) {
            if (document.isPresent()) return document.orElseThrow();
            if (baseline == null) throw new IllegalArgumentException("delta delivery requires a baseline document");
            DocumentDelta change = delta.orElseThrow();
            if (!change.baselineDigest().equals(baseline.digest())
                    || change.baselineRevision() != baseline.revision()) {
                throw new IllegalArgumentException("baseline does not match the negotiated delta");
            }
            Map<String, Object> rebuilt = change.applyTo(baseline.body);
            return new Document(offer.revision(), offer.digest(), rebuilt);
        }

        public Delivery asFullDelivery(Document baseline) {
            return new Delivery(offer, reconstruct(baseline));
        }
    }

    public record Ack(ObservedCursor cursor, boolean replayed) {}

    private record Reply(int status, Map<String, Object> body, java.net.http.HttpHeaders headers) {}

    private final URI base;
    private final HttpClient http;

    public ConfigClient(URI base) {
        if (!"http".equals(base.getScheme()) || base.getHost() == null || base.getUserInfo() != null
                || base.getQuery() != null || base.getFragment() != null
                || !(base.getPath().isEmpty() || base.getPath().equals("/"))) {
            throw new IllegalArgumentException("expected an HTTP origin with no route");
        }
        this.base = base;
        http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
                .version(HttpClient.Version.HTTP_1_1).followRedirects(HttpClient.Redirect.NEVER).build();
    }

    public long head(TenantKey tenant) throws IOException, InterruptedException {
        return decoded(() -> Json.integer(get(route(tenant) + "/head").body().get("head")));
    }

    public List<Activation> history(TenantKey tenant, long first, int limit) throws IOException, InterruptedException {
        return decoded(() -> Json.array(get(route(tenant) + "/history?from=" + first + "&limit=" + limit)
                .body().get("activations")).stream().map(Activation::parse).toList());
    }

    public String draft(TenantKey tenant, long base, List<?> edits) throws IOException, InterruptedException {
        return decoded(() -> Names.digest(Json.string(post(route(tenant) + "/draft",
                Json.object("base", base, "edits", edits), null).body().get("draft"))));
    }

    public Map<String, Object> preview(TenantKey tenant, String id) throws IOException, InterruptedException {
        return get(route(tenant) + "/preview?draft=" + Names.digest(id)).body();
    }

    public Published publish(TenantKey tenant, long previous, String request, String draft)
            throws IOException, InterruptedException {
        return commit(tenant, "/activate", previous, request, Json.object("requestKey", request, "draft", draft));
    }

    public Published revoke(TenantKey tenant, long previous, String request, long target)
            throws IOException, InterruptedException {
        return commit(tenant, "/revoke", previous, request, Json.object("requestKey", request, "target", target));
    }

    private Published commit(TenantKey tenant, String endpoint, long parent, String key, Object request)
            throws IOException, InterruptedException {
        return decoded(() -> {
            Reply reply = post(route(tenant) + endpoint, request, Response.revisionTag(parent));
            var activation = Activation.parse(reply.body().get("activation"));
            String received = Json.string(reply.body().get("requestKey"));
            if (!activation.tenant().equals(tenant) || parent != activation.parent() || !key.equals(received)) {
                throw new IllegalArgumentException("commit changed command identity");
            }
            return new Published(activation, received, Json.bool(reply.body().get("replayed")));
        });
    }

    public Effective effective(ContextKey context, Long revision, String knownDigest) throws IOException, InterruptedException {
        return decoded(() -> {
            String path = route(context.tenant()) + "/effective" + contextQuery(context, revision);
            String condition = knownDigest == null ? null : Response.digestTag(Names.digest(knownDigest));
            Reply reply = request(path, null, null, condition, 0);
            String etag = reply.headers().firstValue("ETag").orElseThrow(() ->
                    new IllegalArgumentException("effective response lacks ETag"));
            long observed = reply.headers().firstValueAsLong("X-ConfigLoom-Revision").orElseThrow();
            String digest = Names.digest(etag.replace("\"", ""));
            if (revision != null && revision != observed) throw new IllegalArgumentException("wrong document revision");
            if (reply.status() == 304) {
                if (!digest.equals(knownDigest)) throw new IllegalArgumentException("304 digest differs from condition");
                return new Effective(observed, digest, Optional.empty());
            }
            Document document = Document.parse(reply.body());
            if (!document.context().equals(context) || !document.digest().equals(digest)
                    || document.revision() != observed) {
                throw new IllegalArgumentException("effective response identity mismatch");
            }
            return new Effective(observed, digest, Optional.of(document));
        });
    }

    public Map<String, Object> explain(ContextKey context, Long revision, String key) throws IOException, InterruptedException {
        return get(route(context.tenant()) + "/explain" + contextQuery(context, revision) + "&key=" + Names.key(key)).body();
    }

    public SubscriptionState register(SubscriberKey key, ContextKey context) throws IOException, InterruptedException {
        if (!key.tenant().equals(context.tenant())) throw new IllegalArgumentException("context tenant differs");
        return decoded(() -> {
            Reply reply = post(route(key.tenant()) + "/subscriptions",
                    Json.object("id", key.id(), "env", context.environment(), "app", context.application()), null);
            SubscriptionState state = SubscriptionState.parse(reply.body());
            if (!state.subscriber().equals(key) || !state.context().equals(context)) {
                throw new IllegalArgumentException("registration changed context");
            }
            return state;
        });
    }

    public SubscriptionState state(SubscriberKey key) throws IOException, InterruptedException {
        return decoded(() -> {
            SubscriptionState state = SubscriptionState.parse(get(route(key)).body());
            if (!state.subscriber().equals(key)) throw new IllegalArgumentException("response changed subscriber identity");
            return state;
        });
    }

    public Optional<Delivery> poll(SubscriberKey key, long waitMs) throws IOException, InterruptedException {
        if (waitMs < 0 || waitMs > 30_000) throw new IllegalArgumentException("poll wait outside 0..30000");
        return decoded(() -> {
            Reply reply = request(route(key) + "/poll?waitMs=" + waitMs, null, null, null, waitMs);
            if (reply.status() == 204) return Optional.empty();
            return Optional.of(parseFullDelivery(key, reply));
        });
    }

    public Optional<DeltaDelivery> pollDelta(SubscriberKey key, long waitMs)
            throws IOException, InterruptedException {
        if (waitMs < 0 || waitMs > 30_000) throw new IllegalArgumentException("poll wait outside 0..30000");
        return decoded(() -> {
            Reply reply = request(route(key) + "/poll?waitMs=" + waitMs + "&representation=delta",
                    null, null, null, waitMs);
            if (reply.status() == 204) return Optional.empty();
            return Optional.of(parseDeltaDelivery(key, reply));
        });
    }

    /** Re-fetches the current logical offer as a full representation, ignoring any local delta state. */
    public Delivery fetch(SubscriberKey key) throws IOException, InterruptedException {
        return decoded(() -> parseFullDelivery(key, get(route(key) + "/fetch")));
    }

    /**
     * Re-fetches the current logical offer with delta negotiation. The same offer token is returned
     * in either representation; a missing baseline on the client is repaired with a full body so the
     * target still needs a single acknowledgement.
     */
    public DeltaDelivery fetchDelta(SubscriberKey key) throws IOException, InterruptedException {
        return decoded(() -> parseDeltaDelivery(key, get(route(key) + "/fetch?representation=delta")));
    }

    private Delivery parseFullDelivery(SubscriberKey key, Reply reply) {
        Offer offer = Offer.parse(reply.body().get("offer"));
        offer.verify(key);
        requireRepresentation(reply, "FULL");
        Document document = Document.parse(reply.body().get("effective"));
        if (offer.revision() != document.revision() || !offer.digest().equals(document.digest())
                || !document.context().tenant().equals(key.tenant())) {
            throw new IllegalArgumentException("offer and document identity differ");
        }
        return new Delivery(offer, document);
    }

    private DeltaDelivery parseDeltaDelivery(SubscriberKey key, Reply reply) {
        Offer offer = Offer.parse(reply.body().get("offer"));
        offer.verify(key);
        String representation = Json.string(Json.map(reply.body()).get("representation"));
        if (representation.equals("FULL")) {
            Document document = Document.parse(reply.body().get("effective"));
            if (offer.revision() != document.revision() || !offer.digest().equals(document.digest())
                    || !document.context().tenant().equals(key.tenant())) {
                throw new IllegalArgumentException("offer and document identity differ");
            }
            return new DeltaDelivery(offer, Optional.empty(), Optional.of(document));
        }
        if (!representation.equals("DELTA")) {
            throw new IllegalArgumentException("unknown delivery representation " + representation);
        }
        DocumentDelta delta = DocumentDelta.parse(reply.body().get("delta"));
        if (delta.targetRevision() != offer.revision() || !delta.targetDigest().equals(offer.digest())) {
            throw new IllegalArgumentException("delta target does not match offer");
        }
        return new DeltaDelivery(offer, Optional.of(delta), Optional.empty());
    }

    private static void requireRepresentation(Reply reply, String expected) {
        String representation = Json.string(Json.map(reply.body()).get("representation"));
        if (!representation.equals(expected)) {
            throw new IllegalArgumentException("expected " + expected + " representation");
        }
    }

    public Ack ack(SubscriberKey key, Offer offer) throws IOException, InterruptedException {
        return decoded(() -> {
            Reply reply = post(route(key) + "/ack", Json.object("token", offer.token(), "digest", offer.digest()), null);
            ObservedCursor cursor = ObservedCursor.parse(reply.body().get("cursor"));
            if (!cursor.applied().equals(offer)) throw new IllegalArgumentException("acknowledgement returned another offer");
            return new Ack(cursor, Json.bool(reply.body().get("replayed")));
        });
    }

    public Map<String, Object> metrics() throws IOException, InterruptedException {
        return get("/v1/metrics").body();
    }

    public Map<String, Object> health() throws IOException, InterruptedException {
        return get("/v1/health").body();
    }

    private Reply get(String path) throws IOException, InterruptedException {
        return request(path, null, null, null, 0);
    }

    private Reply post(String path, Object body, String match) throws IOException, InterruptedException {
        return request(path, body, match, null, 0);
    }

    private Reply request(String path, Object body, String match, String condition, long wait)
            throws IOException, InterruptedException {
        var builder = HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofMillis(wait + 10_000))
                .header("Accept", "application/json");
        if (match != null) builder.header("If-Match", match);
        if (condition != null) builder.header("If-None-Match", condition);
        if (body == null) {
            builder.GET();
        } else {
            builder.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofByteArray(Json.bytes(body)));
        }
        var reply = http.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream());
        try (var bytes = reply.body()) {
            byte[] content = bytes.readNBytes(MAX_RESPONSE + 1);
            if (content.length > MAX_RESPONSE) throw new IOException("ConfigLoom response exceeds size limit");
            int status = reply.statusCode();
            if (status == 204 || status == 304) {
                if (content.length != 0) throw new IOException("unexpected body for empty response");
                return new Reply(status, Map.of(), reply.headers());
            }
            Map<String, Object> decoded;
            try {
                decoded = Json.map(Json.parse(content));
                if (status >= 400) throw new Rejected(status, decoded);
            } catch (IllegalArgumentException invalid) {
                throw new IOException("invalid ConfigLoom response at HTTP " + status, invalid);
            }
            if (status != 200 && status != 201) throw new IOException("unexpected response status " + status);
            return new Reply(status, decoded, reply.headers());
        }
    }

    private static String route(TenantKey tenant) {
        return "/v1/tenants/" + tenant.value();
    }

    private static String route(SubscriberKey key) {
        return route(key.tenant()) + "/subscriptions/" + key.id();
    }

    private static String contextQuery(ContextKey key, Long revision) {
        return "?env=" + key.environment() + "&app=" + key.application()
                + (revision == null ? "" : "&revision=" + revision);
    }

    @FunctionalInterface
    private interface Decoded<T> {
        T read() throws IOException, InterruptedException;
    }

    private static <T> T decoded(Decoded<T> action) throws IOException, InterruptedException {
        try {
            return action.read();
        } catch (IllegalArgumentException | java.util.NoSuchElementException invalid) {
            throw new IOException("invalid ConfigLoom response fields", invalid);
        }
    }

    @Override
    public void close() {
        http.close();
    }
}

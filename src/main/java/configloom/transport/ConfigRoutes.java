package configloom.transport;

import configloom.ConfigLoom;
import configloom.catalog.ContextKey;
import configloom.catalog.TenantKey;
import configloom.Json;
import configloom.Problem;
import configloom.Settings;
import configloom.observe.SubscriberKey;
import configloom.release.Activation;

import java.io.IOException;

final class ConfigRoutes {
    private final ConfigLoom loom;
    private final LongPollHandler polls;

    ConfigRoutes(ConfigLoom loom, Settings settings) {
        this.loom = loom;
        polls = new LongPollHandler(loom.observations(), settings.waiterLimit(), settings.pollLimitMs());
    }

    Response handle(Request request) throws IOException, InterruptedException {
        String[] parts = request.route();
        if (parts.length < 2 || !parts[0].equals("v1")) throw unknown();
        if (parts.length == 2 && parts[1].equals("health")) {
            request.requireMethod("GET");
            request.queryFields();
            loom.releases().requireReadable();
            return Response.json(200, Json.object("protocol", 1, "status", "ready"));
        }
        if (parts.length == 2 && parts[1].equals("metrics")) {
            request.requireMethod("GET");
            request.queryFields();
            return Response.json(200, loom.metrics().describe());
        }
        if (parts.length < 4 || !parts[1].equals("tenants")) throw unknown();
        TenantKey tenant = new TenantKey(parts[2]);
        if (parts[3].equals("subscriptions")) return subscription(request, tenant, parts);
        if (parts.length != 4) throw unknown();
        return switch (parts[3]) {
            case "head" -> head(request, tenant);
            case "history" -> history(request, tenant);
            case "draft" -> draft(request, tenant);
            case "preview" -> preview(request, tenant);
            case "revoke-preview" -> revokePreview(request, tenant);
            case "activate" -> activate(request, tenant);
            case "revoke" -> revoke(request, tenant);
            case "effective" -> effective(request, tenant);
            case "explain" -> explain(request, tenant);
            default -> throw unknown();
        };
    }

    private Response head(Request request, TenantKey tenant) {
        request.requireMethod("GET");
        request.queryFields();
        long head = loom.releases().head(tenant);
        return Response.json(200, Json.object("tenant", tenant.value(), "head", head))
                .with("ETag", Response.revisionTag(head));
    }

    private Response history(Request request, TenantKey tenant) {
        request.requireMethod("GET");
        request.queryFields("from", "limit");
        long limit = request.queryLong("limit", 32);
        if (limit > 256) throw new IllegalArgumentException("history limit exceeds 256");
        var page = loom.releases().activations(tenant, request.queryLong("from", 1), (int) limit);
        return Response.json(200, Json.object("activations", page.stream().map(Activation::json).toList()));
    }

    private Response draft(Request request, TenantKey tenant) throws IOException {
        request.requireMethod("POST");
        request.queryFields();
        var body = request.jsonBody();
        Json.fields(body, "base", "edits");
        var draft = loom.releases().draft(tenant, Json.integer(body.get("base")), body.get("edits"));
        return Response.json(201, Json.object("draft", draft.id(), "base", draft.base(), "edits", draft.edits().size()));
    }

    private Response preview(Request request, TenantKey tenant) throws IOException {
        request.requireMethod("GET");
        request.queryFields("draft");
        return Response.json(200, loom.releases().preview(tenant, request.requiredQuery("draft")).json());
    }

    /**
     * Pin the current head and the revoke target, then classify registered subscriptions.
     * The preconditions are explicit: If-Match must name the current head and the target must
     * exist. The head the response pins is returned so a later revoke can reuse it.
     */
    private Response revokePreview(Request request, TenantKey tenant) throws IOException {
        request.requireMethod("GET");
        request.queryFields("target");
        long target = Request.unsigned(request.requiredQuery("target"), "target");
        var candidate = loom.releases().revokeCandidate(tenant, target);
        String pinned = request.header("If-Match");
        if (pinned != null) {
            if (!pinned.strip().equals(Response.revisionTag(candidate.parent()))) {
                throw new Problem(409, "HEAD_CHANGED", "preview head is stale",
                        Json.object("expected", candidate.parent()));
            }
        }
        var summary = loom.releases().validate(candidate.material(), candidate.revision());
        if (!summary.valid()) {
            throw new Problem(422, "INVALID_CANDIDATE", "revoke material cannot resolve all contexts", summary.json());
        }
        var impact = loom.observations().revokeImpact(candidate);
        var body = new java.util.TreeMap<String, Object>();
        body.put("tenant", impact.tenant().value());
        body.put("parent", impact.parent());
        body.put("target", impact.target());
        body.put("revision", impact.revision());
        body.put("counts", impact.counts().json());
        body.put("subscriptions", impact.json().get("subscriptions"));
        body.put("candidate", summary.json());
        return Response.json(200, body)
                .with("ETag", Response.revisionTag(candidate.parent()));
    }

    private Response activate(Request request, TenantKey tenant) throws IOException {
        request.requireMethod("POST");
        request.queryFields();
        long expected = request.expectedHead();
        var body = request.jsonBody();
        Json.fields(body, "requestKey", "draft");
        var result = loom.releases().publish(tenant, expected, Json.string(body.get("requestKey")),
                Json.string(body.get("draft")));
        return commit(result);
    }

    private Response revoke(Request request, TenantKey tenant) throws IOException {
        request.requireMethod("POST");
        request.queryFields();
        long expected = request.expectedHead();
        var body = request.jsonBody();
        Json.fields(body, "requestKey", "target");
        var result = loom.releases().revoke(tenant, expected, Json.string(body.get("requestKey")),
                Json.integer(body.get("target")));
        return commit(result);
    }

    private static Response commit(configloom.release.ReleaseService.Result result) {
        return Response.json(result.replayed() ? 200 : 201, result.json())
                .with("ETag", Response.revisionTag(result.receipt().activation().revision()));
    }

    private Response effective(Request request, TenantKey tenant) throws IOException {
        request.requireMethod("GET");
        request.queryFields("env", "app", "revision");
        var context = requestContext(request, tenant);
        var document = loom.releases().effective(context, revision(request));
        String tag = Response.digestTag(document.digest());
        boolean known = matches(request.header("If-None-Match"), tag);
        return (known ? Response.empty(304) : Response.json(200, document.json()))
                .with("ETag", tag).with("X-ConfigLoom-Revision", Long.toString(document.revision()));
    }

    private Response explain(Request request, TenantKey tenant) throws IOException {
        request.requireMethod("GET");
        request.queryFields("env", "app", "revision", "key");
        return Response.json(200, loom.releases().effective(requestContext(request, tenant), revision(request))
                .explain(request.requiredQuery("key")));
    }

    private static ContextKey requestContext(Request request, TenantKey tenant) {
        return new ContextKey(tenant, request.requiredQuery("env"), request.requiredQuery("app"));
    }

    private static Long revision(Request request) {
        String revision = request.query("revision");
        return revision == null ? null : Request.unsigned(revision, "revision");
    }

    private static boolean matches(String raw, String tag) {
        if (raw == null) return false;
        for (String item : raw.split(",")) {
            String candidate = item.strip();
            if (candidate.startsWith("W/")) candidate = candidate.substring(2);
            if (candidate.equals("*") || candidate.equals(tag)) return true;
        }
        return false;
    }

    private Response subscription(Request request, TenantKey tenant, String[] parts)
            throws IOException, InterruptedException {
        if (parts.length == 4) {
            request.requireMethod("POST");
            request.queryFields();
            var body = request.jsonBody();
            Json.fields(body, "id", "env", "app");
            var key = new SubscriberKey(tenant, Json.string(body.get("id")));
            var context = new ContextKey(tenant, Json.string(body.get("env")), Json.string(body.get("app")));
            return Response.json(200, loom.observations().register(key, context).json());
        }
        if (parts.length > 6) throw unknown();
        var key = new SubscriberKey(tenant, parts[4]);
        if (parts.length == 5) {
            request.requireMethod("GET");
            request.queryFields();
            return Response.json(200, loom.observations().state(key).json());
        }
        return switch (parts[5]) {
            case "poll" -> polls.poll(request, key);
            case "ack" -> ack(request, key);
            default -> throw unknown();
        };
    }

    private Response ack(Request request, SubscriberKey key) throws IOException {
        request.requireMethod("POST");
        request.queryFields();
        var body = request.jsonBody();
        Json.fields(body, "token", "digest");
        return Response.json(200, loom.observations().ack(key, Json.string(body.get("token")),
                Json.string(body.get("digest"))).json());
    }

    private static Problem unknown() {
        return Problem.missing("UNKNOWN_ROUTE", "no such ConfigLoom v1 route");
    }
}

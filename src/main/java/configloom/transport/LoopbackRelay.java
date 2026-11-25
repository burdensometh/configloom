package configloom.transport;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import configloom.Problem;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

/** A stateless v1 endpoint used to exercise transport replacement without moving cursor state. */
public final class LoopbackRelay implements AutoCloseable {
    private static final List<String> REQUEST_HEADERS = List.of("Content-Type", "Accept", "If-Match", "If-None-Match");
    private static final List<String> RESPONSE_HEADERS = List.of(
            "Content-Type", "ETag", "Cache-Control", "X-ConfigLoom-Protocol", "X-ConfigLoom-Revision");
    private static final int MAX_REQUEST = 4 * 1024 * 1024;
    private static final int MAX_RESPONSE = 12 * 1024 * 1024;

    private final HttpServer server;
    private final URI origin;
    private final HttpClient upstream;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore slots = new Semaphore(128);
    private final AtomicBoolean closed = new AtomicBoolean();

    public static LoopbackRelay start(URI upstream, int port) throws IOException {
        if (!"http".equals(upstream.getScheme()) || upstream.getHost() == null || upstream.getPort() <= 0
                || upstream.getUserInfo() != null || upstream.getQuery() != null || upstream.getFragment() != null
                || !(upstream.getPath().isEmpty() || upstream.getPath().equals("/"))
                || !InetAddress.getByName(upstream.getHost()).isLoopbackAddress()) {
            throw new IllegalArgumentException("relay requires a fixed loopback HTTP origin");
        }
        return new LoopbackRelay(upstream, port);
    }

    private LoopbackRelay(URI origin, int port) throws IOException {
        this.origin = origin;
        server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), port), 64);
        upstream = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(3)).followRedirects(HttpClient.Redirect.NEVER).build();
        server.createContext("/", this::forward);
        server.setExecutor(workers);
        server.start();
    }

    public URI uri() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    private void forward(HttpExchange exchange) throws IOException {
        boolean reserved = slots.tryAcquire();
        try {
            if (!reserved) {
                error(exchange, 429, "RELAY_BUSY", "relay slots are busy");
                return;
            }
            if (!exchange.getRequestURI().getRawPath().startsWith("/v1/")) {
                error(exchange, 404, "UNKNOWN_ROUTE", "relay only forwards ConfigLoom v1 routes");
                return;
            }
            HttpRequest request = request(exchange);
            HttpResponse<java.io.InputStream> response;
            try {
                response = upstream.send(request, HttpResponse.BodyHandlers.ofInputStream());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException unavailable) {
                error(exchange, 502, "UPSTREAM", "authority connection ended");
                return;
            }
            transmit(exchange, response);
        } catch (Problem error) {
            Response.json(error.status(), error.body()).send(exchange);
        } finally {
            exchange.close();
            if (reserved) slots.release();
        }
    }

    private HttpRequest request(HttpExchange exchange) throws IOException {
        var target = URI.create(origin.getScheme() + "://" + origin.getRawAuthority() + exchange.getRequestURI());
        var builder = HttpRequest.newBuilder(target).timeout(Duration.ofSeconds(40));
        for (String key : REQUEST_HEADERS) {
            var values = exchange.getRequestHeaders().get(key);
            if (values != null) values.forEach(value -> builder.header(key, value));
        }
        return switch (exchange.getRequestMethod()) {
            case "GET" -> builder.GET().build();
            case "POST" -> {
                byte[] body = exchange.getRequestBody().readNBytes(MAX_REQUEST + 1);
                if (body.length > MAX_REQUEST) throw new Problem(413, "BODY_LIMIT", "relay request exceeds byte limit");
                yield builder.POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
            }
            default -> throw new Problem(405, "METHOD", "relay supports ConfigLoom GET and POST");
        };
    }

    private void transmit(HttpExchange exchange, HttpResponse<java.io.InputStream> response) throws IOException {
        try (var input = response.body()) {
            byte[] bytes = input.readNBytes(MAX_RESPONSE + 1);
            if (bytes.length > MAX_RESPONSE) {
                error(exchange, 502, "UPSTREAM_LIMIT", "authority response exceeds byte limit");
                return;
            }
            for (String key : RESPONSE_HEADERS) {
                response.headers().firstValue(key).ifPresent(value -> exchange.getResponseHeaders().set(key, value));
            }
            int status = response.statusCode();
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length != 0) {
                try (var output = exchange.getResponseBody()) {
                    output.write(bytes);
                }
            }
        }
    }

    private static void error(HttpExchange exchange, int status, String code, String message) throws IOException {
        Response.json(status, new Problem(status, code, message).body()).send(exchange);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        server.stop(0);
        workers.shutdownNow();
        workers.close();
        upstream.close();
    }
}

package configloom.transport;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import configloom.ConfigLoom;
import configloom.Boundary;
import configloom.Problem;
import configloom.Settings;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Clock;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ConfigHttpServer implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(ConfigHttpServer.class.getName());
    private final HttpServer server;
    private final ConfigLoom loom;
    private final ExecutorService executor;
    private final ConfigRoutes routes;
    private final Settings settings;
    private final Semaphore requests;
    private final AtomicBoolean closed = new AtomicBoolean();

    private ConfigHttpServer(HttpServer server, ConfigLoom loom, Settings settings) {
        this.server = server;
        this.loom = loom;
        this.settings = settings;
        this.routes = new ConfigRoutes(loom, settings);
        this.requests = new Semaphore(settings.workerLimit());
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
        server.createContext("/", this::serve);
        server.setExecutor(executor);
        server.start();
    }

    public static ConfigHttpServer start(Settings settings, Clock clock, Boundary boundary) throws IOException {
        ConfigLoom loom = ConfigLoom.open(settings, clock, boundary);
        HttpServer server = null;
        try {
            server = HttpServer.create(new InetSocketAddress(settings.host(), settings.port()), 64);
            return new ConfigHttpServer(server, loom, settings);
        } catch (IOException | RuntimeException failure) {
            if (server != null) server.stop(0);
            try {
                loom.close();
            } catch (IOException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    public URI uri() {
        String host = server.getAddress().getAddress().getHostAddress();
        if (host.contains(":")) host = "[" + host + "]";
        return URI.create("http://" + host + ":" + server.getAddress().getPort());
    }

    private void serve(HttpExchange exchange) {
        boolean admitted = requests.tryAcquire();
        try {
            Response response = admitted ? dispatch(exchange)
                    : Response.json(429, new Problem(429, "REQUEST_SLOTS", "request slots are busy").body());
            response.send(exchange);
        } catch (IOException io) {
            LOG.log(System.Logger.Level.DEBUG, "connection ended", io);
        } finally {
            exchange.close();
            if (admitted) requests.release();
        }
    }

    private Response dispatch(HttpExchange exchange) {
        try {
            return routes.handle(new Request(exchange, settings.bodyLimit()));
        } catch (Problem problem) {
            return Response.json(problem.status(), problem.body());
        } catch (IllegalArgumentException malformed) {
            return Response.json(400, new Problem(400, "BAD_REQUEST", malformed.getMessage()).body());
        } catch (IOException io) {
            LOG.log(System.Logger.Level.WARNING, "operation crossed I/O failure", io);
            return Response.json(503, new Problem(503, "IO_FAILURE", "operation result may require recovery").body());
        } catch (InterruptedException stop) {
            Thread.currentThread().interrupt();
            return Response.json(503, new Problem(503, "INTERRUPTED", "request interrupted").body());
        } catch (RuntimeException fault) {
            LOG.log(System.Logger.Level.ERROR, "request failed", fault);
            return Response.json(500, new Problem(500, "INTERNAL", "request could not be processed").body());
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) return;
        server.stop(0);
        executor.shutdownNow();
        executor.close();
        loom.close();
    }
}

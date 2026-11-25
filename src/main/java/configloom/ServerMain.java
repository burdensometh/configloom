package configloom;

import configloom.Boundary;
import configloom.Settings;
import configloom.transport.ConfigHttpServer;
import configloom.transport.LoopbackRelay;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Clock;
import java.util.concurrent.CountDownLatch;

public final class ServerMain {
    private ServerMain() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.println("java -jar build/configloom.jar [config/server.properties]");
            System.out.println("java -jar build/configloom.jar relay LOOPBACK_UPSTREAM [PORT]");
            return;
        }
        if (args.length > 0 && args[0].equals("relay")) {
            if (args.length < 2 || args.length > 3) throw new IllegalArgumentException("relay requires upstream and optional port");
            int port = args.length == 3 ? Integer.parseInt(args[2]) : 0;
            var relay = LoopbackRelay.start(URI.create(args[1]), port);
            hold(relay, "CONFIGLOOM_RELAY_READY uri=" + relay.uri() + " upstream=" + args[1]);
            return;
        }
        if (args.length > 1) throw new IllegalArgumentException("pass one server configuration file");
        Settings settings = Settings.load(Path.of(args.length == 1 ? args[0] : "config/server.properties"));
        var server = ConfigHttpServer.start(settings, Clock.systemUTC(), Boundary.NONE);
        hold(server, "CONFIGLOOM_READY uri=" + server.uri() + " data=" + settings.data());
    }

    private static void hold(AutoCloseable service, String ready) throws Exception {
        var stopped = new CountDownLatch(1);
        Thread hook = Thread.ofPlatform().name("configloom-shutdown").unstarted(() -> {
            try {
                service.close();
            } catch (Exception problem) {
                System.err.println("shutdown: " + problem.getMessage());
            } finally {
                stopped.countDown();
            }
        });
        Runtime.getRuntime().addShutdownHook(hook);
        System.out.println(ready);
        System.out.flush();
        try {
            stopped.await();
        } catch (InterruptedException stoppedWaiting) {
            try {
                service.close();
            } catch (IOException close) {
                stoppedWaiting.addSuppressed(close);
            }
            throw stoppedWaiting;
        }
    }
}

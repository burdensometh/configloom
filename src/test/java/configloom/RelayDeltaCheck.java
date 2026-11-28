package configloom;

import configloom.catalog.Scope;
import configloom.observe.SubscriberKey;
import configloom.transport.ConfigClient;
import configloom.transport.LoopbackRelay;

import static configloom.Support.*;

/** Delta negotiation must survive transport replacement through a stateless relay. */
public final class RelayDeltaCheck {
    private RelayDeltaCheck() {}

    public static void main(String[] args) throws Exception {
        verify();
    }

    static void main0() throws Exception {
        verify();
    }

    private static void verify() throws Exception {
        try (var dir = new Scratch(); var run = server(dir.root, Boundary.NONE);
             var relay = LoopbackRelay.start(run.uri(), 0);
             var direct = new ConfigClient(run.uri());
             var viaRelay = new ConfigClient(relay.uri())) {
            var key = new SubscriberKey(EAST, "relay-delta");
            direct.register(key, API);
            publish(direct, EAST, 0, "r1", edit(Scope.tenant(), "x", 1));
            viaRelay.ack(key, viaRelay.poll(key, 0).orElseThrow().offer());
            publish(direct, EAST, 1, "r2", edit(Scope.tenant(), "x", 2), edit(Scope.tenant(), "y", 3));

            var overRelay = viaRelay.pollDelta(key, 0).orElseThrow();
            check(overRelay.deltaEncoded(), "relay stripped delta negotiation");
            var directFull = direct.fetch(key);
            equal(overRelay.offer().token(), directFull.offer().token());

            var baseline = document(direct, API, 1L);
            var rebuilt = overRelay.reconstruct(baseline);
            equal(directFull.document().digest(), rebuilt.digest());
            viaRelay.ack(key, overRelay.offer());
            check(viaRelay.pollDelta(key, 0).isEmpty(), "relay redelivered an acknowledged offer");
            System.out.println("RELAY DELTA PASS");
        }
    }
}

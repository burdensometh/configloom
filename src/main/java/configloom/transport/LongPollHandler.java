package configloom.transport;

import configloom.Problem;
import configloom.observe.ObservationService;
import configloom.observe.SubscriberKey;

import java.io.IOException;
import java.util.concurrent.Semaphore;

final class LongPollHandler {
    private final ObservationService observations;
    private final Semaphore guards;
    private final long waitLimit;

    LongPollHandler(ObservationService observations, int maxWaiters, long waitLimit) {
        this.observations = observations;
        this.guards = new Semaphore(maxWaiters);
        this.waitLimit = waitLimit;
    }

    static boolean deltaRequested(Request request) {
        String representation = request.query("representation");
        if (representation == null) return false;
        if (!representation.equals("delta")) {
            throw new IllegalArgumentException("representation must be \"delta\" when present");
        }
        return true;
    }

    Response poll(Request request, SubscriberKey key) throws IOException, InterruptedException {
        request.requireMethod("GET");
        request.queryFields("waitMs", "representation");
        boolean delta = deltaRequested(request);
        long wait = request.queryLong("waitMs", 0);
        if (wait > waitLimit) throw new IllegalArgumentException("waitMs exceeds server limit");
        if (wait == 0) return compute(key, wait, delta);
        if (!guards.tryAcquire()) {
            throw new Problem(429, "POLL_SLOTS", "long-poll slots are busy");
        }
        try {
            return compute(key, wait, delta);
        } finally {
            guards.release();
        }
    }

    Response fetch(Request request, SubscriberKey key) throws IOException {
        request.requireMethod("GET");
        request.queryFields("representation");
        boolean delta = deltaRequested(request);
        var delivery = observations.fetch(key, delta);
        return Response.json(200, delivery.json()).with("ETag", Response.digestTag(delivery.offer().digest()));
    }

    private Response compute(SubscriberKey key, long wait, boolean delta)
            throws IOException, InterruptedException {
        var result = observations.poll(key, wait, delta);
        if (result.isEmpty()) return Response.empty(204);
        var delivery = result.orElseThrow();
        return Response.json(200, delivery.json()).with("ETag", Response.digestTag(delivery.offer().digest()));
    }
}

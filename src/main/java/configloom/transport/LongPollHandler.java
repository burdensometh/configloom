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

    Response poll(Request request, SubscriberKey key) throws IOException, InterruptedException {
        request.requireMethod("GET");
        request.queryFields("waitMs");
        long wait = request.queryLong("waitMs", 0);
        if (wait > waitLimit) throw new IllegalArgumentException("waitMs exceeds server limit");
        if (wait == 0) return compute(key, wait);
        if (!guards.tryAcquire()) {
            throw new Problem(429, "POLL_SLOTS", "long-poll slots are busy");
        }
        try {
            return compute(key, wait);
        } finally {
            guards.release();
        }
    }

    private Response compute(SubscriberKey key, long wait) throws IOException, InterruptedException {
        var result = observations.poll(key, wait);
        if (result.isEmpty()) return Response.empty(204);
        var delivery = result.orElseThrow();
        return Response.json(200, delivery.json()).with("ETag", Response.digestTag(delivery.offer().digest()));
    }
}

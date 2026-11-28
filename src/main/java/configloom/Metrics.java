package configloom;

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

public final class Metrics {
    public enum Count {
        CONTEXT_EVALUATIONS, OVERLAY_DEFINITIONS, GRAPH_EDGES, CANDIDATE_CONTEXTS,
        REVISION_FORCES, CURSOR_WRITES, OFFERS, ACKS, EMPTY_POLLS,
        ACTIVATIONS, WAKE_SIGNALS, WAITERS_WOKEN, CONTRACT_REGISTRATIONS, CONTRACT_VIOLATIONS
    }

    private final Map<Count, LongAdder> counters = new EnumMap<>(Count.class);

    public Metrics() {
        for (Count count : Count.values()) {
            counters.put(count, new LongAdder());
        }
    }

    public void increment(Count count) {
        add(count, 1);
    }

    public void add(Count count, long amount) {
        counters.get(count).add(amount);
    }

    public long read(Count count) {
        return counters.get(count).sum();
    }

    public Map<String, Object> describe() {
        var values = new java.util.TreeMap<String, Object>();
        counters.forEach((name, counter) -> values.put(name.name().toLowerCase(java.util.Locale.ROOT), counter.sum()));
        return values;
    }
}

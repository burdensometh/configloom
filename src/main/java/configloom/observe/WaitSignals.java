package configloom.observe;

import configloom.catalog.TenantKey;
import configloom.Metrics;
import configloom.release.Activation;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

final class WaitSignals {
    private static final class Gate {
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition changed = lock.newCondition();
        private long revision;
    }

    private final Map<TenantKey, Gate> tenants = new ConcurrentHashMap<>();
    private final Metrics metrics;

    WaitSignals(Metrics metrics) {
        this.metrics = metrics;
    }

    private Gate gate(TenantKey tenant) {
        return tenants.computeIfAbsent(tenant, key -> new Gate());
    }

    long generation(TenantKey tenant) {
        Gate gate = gate(tenant);
        gate.lock.lock();
        try {
            return gate.revision;
        } finally {
            gate.lock.unlock();
        }
    }

    void signal(Activation activation) {
        Gate gate = gate(activation.tenant());
        gate.lock.lock();
        try {
            if (activation.revision() > gate.revision) {
                gate.revision = activation.revision();
                metrics.increment(Metrics.Count.WAKE_SIGNALS);
                gate.changed.signalAll();
            }
        } finally {
            gate.lock.unlock();
        }
    }

    void await(TenantKey tenant, long after, long nanos) throws InterruptedException {
        Gate gate = gate(tenant);
        gate.lock.lockInterruptibly();
        try {
            long left = nanos;
            while (gate.revision == after && left > 0) {
                left = gate.changed.awaitNanos(left);
            }
            if (gate.revision != after) metrics.increment(Metrics.Count.WAITERS_WOKEN);
        } finally {
            gate.lock.unlock();
        }
    }
}

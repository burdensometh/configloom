package configloom.observe;

import configloom.catalog.ContextKey;
import configloom.catalog.TenantKey;
import configloom.Metrics;
import configloom.release.Activation;

import java.util.Map;
import java.util.Set;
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
    private final Map<ContextKey, Gate> contexts = new ConcurrentHashMap<>();
    private final Metrics metrics;

    WaitSignals(Metrics metrics) {
        this.metrics = metrics;
    }

    private Gate tenantGate(TenantKey tenant) {
        return tenants.computeIfAbsent(tenant, key -> new Gate());
    }

    private Gate contextGate(ContextKey context) {
        return contexts.computeIfAbsent(context, key -> new Gate());
    }

    // Tenant generations are only read to close the empty-check/wait-register gap; waiters park
    // on the context gates so narrow activations stay confined to the affected contexts.
    long generation(TenantKey tenant) {
        Gate gate = tenantGate(tenant);
        gate.lock.lock();
        try {
            return gate.revision;
        } finally {
            gate.lock.unlock();
        }
    }

    long contextGeneration(ContextKey context) {
        Gate gate = contextGate(context);
        gate.lock.lock();
        try {
            return gate.revision;
        } finally {
            gate.lock.unlock();
        }
    }

    void signal(Activation activation, Set<ContextKey> affected) {
        Gate tenant = tenantGate(activation.tenant());
        tenant.lock.lock();
        try {
            if (activation.revision() > tenant.revision) {
                tenant.revision = activation.revision();
                metrics.increment(Metrics.Count.WAKE_SIGNALS);
                tenant.changed.signalAll();
            }
        } finally {
            tenant.lock.unlock();
        }
        for (ContextKey context : affected) {
            if (!context.tenant().equals(activation.tenant())) {
                throw new IllegalArgumentException("affected context belongs to another tenant");
            }
            Gate gate = contextGate(context);
            gate.lock.lock();
            try {
                if (activation.revision() > gate.revision) {
                    gate.revision = activation.revision();
                    metrics.increment(Metrics.Count.CONTEXT_WAKES);
                    gate.changed.signalAll();
                }
            } finally {
                gate.lock.unlock();
            }
        }
    }

    void awaitContext(ContextKey context, long after, long nanos) throws InterruptedException {
        Gate gate = contextGate(context);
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

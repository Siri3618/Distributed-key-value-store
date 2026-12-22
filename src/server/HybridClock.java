package server;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Issues timestamps for new writes, in microseconds since 1970.
 *
 * Timestamps follow the wall clock but never repeat or go backwards, and always exceed every timestamp
 * this node has seen from others. So a write made after seeing another one gets a higher version, even if
 * this machine's wall clock is behind.
 */
class HybridClock {
    private final AtomicLong last = new AtomicLong();

    long next() {
        long now = System.currentTimeMillis() * 1000;
        return last.updateAndGet(previous -> Math.max(previous + 1, now));
    }

    void observe(long timestamp) {
        last.accumulateAndGet(timestamp, Math::max);
    }
}

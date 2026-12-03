package com.palmyralabs.taskmesh.max.lane;

/** How many threads to remove when a partition runs above its target latency (2026-12-03). */
@FunctionalInterface
public interface AllotmentReduction {

    /** @return threads to remove, {@code >= 0}; {@code latencyMicros > targetMicros} */
    int decrease(long latencyMicros, long targetMicros, int allotment);

    /**
     * Multiplicative: the allotment scaled by {@code T / L}, so the load falls in proportion to how far
     * latency is over target, and a large partition sheds more. Bench (T 284 ms, from 24): 22 at 300 ms,
     * 21 at 320 ms, 12 at 568 ms, 5 at 1,280 ms (a failing source, capped). At least one.
     */
    static AllotmentReduction ratio() {
        return (latency, target, allotment) -> latency <= 0 ? 0
                : Math.max(1, allotment - (int) Math.floor((double) allotment * target / latency));
    }
}

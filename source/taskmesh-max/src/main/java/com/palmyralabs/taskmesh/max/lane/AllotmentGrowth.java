package com.palmyralabs.taskmesh.max.lane;

/** How many threads to add when a partition runs below its target latency (2026-12-03). */
@FunctionalInterface
public interface AllotmentGrowth {

    /** @return threads to add, {@code >= 0}; {@code latencyMicros < targetMicros} */
    int increase(long latencyMicros, long targetMicros, int allotment);

    /**
     * Additive, proportional to the relative gap: {@code round(gain × (T − L) / T)}. Bench (T 284 ms,
     * gain 10): +5 at 145 ms, +3 at 200 ms, +1 at 250 ms. Independent of the allotment's size, so it
     * does not overshoot near the target.
     */
    static AllotmentGrowth gap(double gain) {
        return (latency, target, allotment) -> target <= 0 ? 0
                : (int) Math.max(0, Math.round(gain * (target - latency) / target));
    }
}

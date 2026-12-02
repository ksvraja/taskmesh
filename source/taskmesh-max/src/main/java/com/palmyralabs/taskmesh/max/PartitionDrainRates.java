package com.palmyralabs.taskmesh.max;

import java.util.HashSet;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * How fast each partition drains on this node (2026-12-02): claims per second, counted where every
 * claim happens ({@link PartitionedTaskLedger#claim}) and smoothed once per promotion tick by an
 * EWMA, the same smoothing the consumer's backpressure uses. The promoter sizes each partition's
 * share of the in-flight window from it.
 *
 * <p>A partition's rate is <b>known</b> once it has been observed for {@link #WARMUP_TICKS} ticks;
 * before that (new partition, cold start) the promoter treats it as unlimited. A partition with
 * nothing in flight and no claims in a tick is forgotten.
 */
final class PartitionDrainRates {

    static final double ALPHA = 0.3;
    static final int WARMUP_TICKS = 2;

    private final Map<String, LongAdder> claims = new ConcurrentHashMap<>();
    private final Map<String, Double> rates = new ConcurrentHashMap<>();
    private final Map<String, Integer> ticks = new ConcurrentHashMap<>();
    private long lastTickNanos = -1;

    static String key(String taskType, String partitionKey) {
        return taskType + '\u0000' + partitionKey;
    }

    /** One claim won on this node. */
    void recordClaim(String taskType, String partitionKey) {
        claims.computeIfAbsent(key(taskType, partitionKey), k -> new LongAdder()).increment();
    }

    /** Closes one tick: folds the claims since the last tick into each partition's rate. */
    synchronized void tick(long nowNanos, Set<String> inFlight) {
        if (lastTickNanos < 0) {
            lastTickNanos = nowNanos;
            claims.values().forEach(LongAdder::reset);
            inFlight.forEach(k -> ticks.putIfAbsent(k, 0));
            return;
        }
        double seconds = (nowNanos - lastTickNanos) / 1e9;
        if (seconds < 0.001) {
            return;
        }
        lastTickNanos = nowNanos;
        Set<String> keys = new HashSet<>(inFlight);
        keys.addAll(claims.keySet());
        keys.addAll(rates.keySet());
        for (String k : keys) {
            LongAdder adder = claims.get(k);
            long n = adder == null ? 0 : adder.sumThenReset();
            if (n == 0 && !inFlight.contains(k)) {
                forget(k);
                continue;
            }
            double raw = n / seconds;
            Double previous = rates.get(k);
            rates.put(k, previous == null ? raw : ALPHA * raw + (1 - ALPHA) * previous);
            ticks.merge(k, 1, Integer::sum);
        }
    }

    private void forget(String key) {
        claims.remove(key);
        rates.remove(key);
        ticks.remove(key);
    }

    /** Claims per second, or empty while the partition is still warming up. */
    OptionalDouble rate(String key) {
        Double r = rates.get(key);
        Integer t = ticks.get(key);
        return r == null || t == null || t < WARMUP_TICKS ? OptionalDouble.empty() : OptionalDouble.of(r);
    }
}

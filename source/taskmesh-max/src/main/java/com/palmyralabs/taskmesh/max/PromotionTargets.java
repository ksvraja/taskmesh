package com.palmyralabs.taskmesh.max;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Set;

import com.palmyralabs.taskmesh.api.PartitionWeights;

/**
 * Each partition's share of this node's in-flight window, for one promotion pass (2026-12-02).
 *
 * <ul>
 * <li><b>target</b> = what the partition drains in the window's high horizon
 *     ({@code rate x seconds}, 40 s x X), never below {@code 2 x} what it may run at once. An
 *     absolute amount, not a share: one slow partition gets a small target even when it is the
 *     only one measured. A partition whose rate is not known yet has no target.</li>
 * <li><b>counted</b>: rows beyond a partition's target do not count towards the window, so slow
 *     stock cannot hold the node "full" while other partitions have work.</li>
 * <li><b>excluded</b>: a partition at its target, or held (paused) — the next select skips it.</li>
 * <li><b>room</b>: what a partition may still take in this pass.</li>
 * </ul>
 * Updated as the pass writes rows, so later runs see the earlier ones.
 */
final class PromotionTargets {

    /** Running slots assumed for an uncapped partition when computing its floor. */
    static final int UNCAPPED_FLOOR_RUNNING = 4;

    private final Map<String, Long> inFlight;
    private final Map<String, Long> target = new HashMap<>();
    private final Set<String> held;
    private final String taskType;

    PromotionTargets(String taskType, Map<String, Long> inFlight, PartitionDrainRates rates,
                     double horizonSeconds, PartitionWeights weights, Set<String> held) {
        this.taskType = taskType;
        this.inFlight = new HashMap<>(inFlight);
        this.held = held;
        for (String key : inFlight.keySet()) {
            OptionalDouble r = rates.rate(key);
            if (r.isEmpty()) {
                continue;
            }
            String[] tp = split(key);
            int cap = weights.maxRunning(tp[0], tp[1]);
            long floor = 2L * (cap == Integer.MAX_VALUE ? UNCAPPED_FLOOR_RUNNING : Math.max(1, cap));
            target.put(key, Math.max(floor, (long) Math.ceil(r.getAsDouble() * horizonSeconds)));
        }
    }

    private static String[] split(String key) {
        int sep = key.indexOf('\u0000');
        return new String[] { key.substring(0, sep), key.substring(sep + 1) };
    }

    private String key(String partition) {
        return PartitionDrainRates.key(taskType, partition);
    }

    /** All rows in flight here, whatever their partition. */
    long raw() {
        return inFlight.values().stream().mapToLong(Long::longValue).sum();
    }

    /** Rows that count towards the window: each partition up to its target. */
    long counted() {
        long n = 0;
        for (Map.Entry<String, Long> e : inFlight.entrySet()) {
            Long t = target.get(e.getKey());
            n += t == null ? e.getValue() : Math.min(e.getValue(), t);
        }
        return n;
    }

    /** Partitions of this task type the next select must skip: held, or at their target. */
    Set<String> excluded() {
        Set<String> out = new HashSet<>(held);
        out.addAll(full());
        return out;
    }

    /** Held (paused) partitions: skipped by every run, run 7 included. */
    Set<String> held() {
        return held;
    }

    /** Partitions of this task type at their target (held ones aside). */
    Set<String> full() {
        Set<String> out = new HashSet<>();
        for (Map.Entry<String, Long> e : target.entrySet()) {
            String[] tp = split(e.getKey());
            if (tp[0].equals(taskType) && inFlight.getOrDefault(e.getKey(), 0L) >= e.getValue()) {
                out.add(tp[1]);
            }
        }
        return out;
    }

    /** What a partition of this task type may still take; unlimited while its rate is unknown. */
    long room(String partition) {
        Long t = target.get(key(partition));
        return t == null ? Long.MAX_VALUE : Math.max(0, t - inFlight.getOrDefault(key(partition), 0L));
    }

    /** Replaces the counts with a fresh measurement (after a chunk was partly lost to a peer). */
    void refresh(Map<String, Long> measured) {
        inFlight.clear();
        inFlight.putAll(measured);
    }

    /** Rows just written for a partition of this task type. */
    void added(String partition, int rows) {
        inFlight.merge(key(partition), (long) rows, Long::sum);
    }
}

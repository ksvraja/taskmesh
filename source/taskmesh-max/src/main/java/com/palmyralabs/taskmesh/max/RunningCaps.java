package com.palmyralabs.taskmesh.max;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.api.TaskRef;

/**
 * Running caps per partition on this node (2026-12-01, reworked 2026-12-02): how full each
 * partition is, and which rows of a poll page fit.
 *
 * <p><b>Occupancy</b> = running here (claimed by this process) + waiting in the execution queue
 * (handed out by an earlier poll, not yet claimed) + handed out in this poll. Counting the queue
 * keeps a poll from handing a partition its room again while earlier tasks still wait — those
 * would only reach the cap at claim time and waste a worker.
 *
 * <p>Held in memory only: claims and hand-outs both pass through the ledger.
 */
final class RunningCaps {

    /** Most extra page queries per poll when capped partitions crowd the page. */
    static final int MAX_REFILLS = 4;
    /** A handed-out task never claimed (dropped by the engine) stops counting after this. */
    static final long WAITING_TTL_NANOS = TimeUnit.MINUTES.toNanos(5);

    /**
     * Claimed by this process, by identity: the poll page also returns this node's own running
     * rows, which must not use up their partition's room.
     */
    private final Set<TaskRef> running = ConcurrentHashMap.newKeySet();
    /** Handed out to the engine, not yet claimed: task -> System.nanoTime() of the hand-out. */
    private final Map<TaskRef, Long> waiting = new ConcurrentHashMap<>();

    static String key(String taskType, String partitionKey) {
        return taskType + '\u0000' + partitionKey;
    }

    // ---- claim side

    /** A worker picked the task up (whatever the claim's outcome): it no longer waits. */
    void pickedUp(TaskRef task) {
        waiting.remove(task);
    }

    void claimed(TaskRef task) {
        running.add(task);
    }

    void released(TaskRef task) {
        running.remove(task);
    }

    /** At or over its cap counting running tasks only: a claim beyond it is skipped. */
    boolean atCap(TaskRef task, PartitionWeights weights) {
        if (weights == PartitionWeights.NONE) {
            return false;
        }
        int cap = weights.maxRunning(task.taskType(), task.partitionKey());
        if (cap == Integer.MAX_VALUE) {
            return false;
        }
        int n = 0;
        for (TaskRef r : running) {
            if (r.taskType().equals(task.taskType()) && Objects.equals(r.partitionKey(), task.partitionKey())) {
                n++;
            }
        }
        return n >= cap;
    }

    // ---- poll side

    /**
     * Starts a poll: drops running entries this node no longer holds (a lost lease, a missed
     * release) — never adds any, so a previous process's stale claims after a restart cannot cap
     * a partition — and expires stale waiting entries.
     */
    Poll startPoll(Collection<TaskRef> stillClaimed, PartitionWeights weights, long nowNanos) {
        running.retainAll(new HashSet<>(stillClaimed));
        waiting.values().removeIf(at -> nowNanos - at > WAITING_TTL_NANOS);
        Map<String, Integer> occupied = new HashMap<>();
        running.forEach(r -> occupied.merge(key(r.taskType(), r.partitionKey()), 1, Integer::sum));
        waiting.keySet().forEach(r -> occupied.merge(key(r.taskType(), r.partitionKey()), 1, Integer::sum));
        return new Poll(occupied, weights);
    }

    /** Records what a poll handed out: it now waits in the execution queue. */
    void handedOut(List<TaskRef> rows, long nowNanos) {
        for (TaskRef r : rows) {
            if (!running.contains(r)) {
                waiting.putIfAbsent(r, nowNanos);
            }
        }
    }

    /** One poll's room accounting. */
    final class Poll {

        private final Map<String, Integer> occupied;
        private final Map<String, Integer> handed = new HashMap<>();
        private final PartitionWeights weights;

        private Poll(Map<String, Integer> occupied, PartitionWeights weights) {
            this.occupied = occupied;
            this.weights = weights;
        }

        private int cap(String key) {
            int sep = key.indexOf('\u0000');
            return weights.maxRunning(key.substring(0, sep), key.substring(sep + 1));
        }

        private int used(String key) {
            return occupied.getOrDefault(key, 0) + handed.getOrDefault(key, 0);
        }

        /** Partitions already full before anything is handed out, by task type. */
        Map<String, Set<String>> fullByType() {
            Map<String, Set<String>> out = new HashMap<>();
            for (String key : occupied.keySet()) {
                int cap = cap(key);
                if (cap != Integer.MAX_VALUE && used(key) >= cap) {
                    int sep = key.indexOf('\u0000');
                    out.computeIfAbsent(key.substring(0, sep), t -> new HashSet<>()).add(key.substring(sep + 1));
                }
            }
            return out;
        }

        /** Partitions of one task type that are full now, hand-outs of this poll included. */
        Set<String> full(String taskType) {
            Set<String> keys = new HashSet<>(occupied.keySet());
            keys.addAll(handed.keySet());
            Set<String> out = new HashSet<>();
            for (String key : keys) {
                int sep = key.indexOf('\u0000');
                if (!key.substring(0, sep).equals(taskType)) {
                    continue;
                }
                int cap = cap(key);
                if (cap != Integer.MAX_VALUE && used(key) >= cap) {
                    out.add(key.substring(sep + 1));
                }
            }
            return out;
        }

        /**
         * Adds the candidates that fit to {@code rows}: uncapped partitions, rows already running or
         * waiting here (they use no room — the engine skips them), and capped partitions up to their
         * remaining room. Returns whether any candidate was left out.
         */
        boolean admit(List<TaskRef> candidates, List<TaskRef> rows) {
            Set<TaskRef> seen = new HashSet<>(rows);
            boolean trimmed = false;
            for (TaskRef r : candidates) {
                if (!seen.add(r)) {
                    continue;
                }
                int cap = weights.maxRunning(r.taskType(), r.partitionKey());
                if (cap == Integer.MAX_VALUE || running.contains(r) || waiting.containsKey(r)) {
                    rows.add(r);
                    continue;
                }
                String key = key(r.taskType(), r.partitionKey());
                if (used(key) < cap) {
                    rows.add(r);
                    handed.merge(key, 1, Integer::sum);
                } else {
                    trimmed = true;
                }
            }
            return trimmed;
        }

        Map<String, Integer> occupied() {
            return new TreeMap<>(occupied);
        }
    }

    /** Debug summary: rows per partition. */
    static Map<String, Integer> byPartition(Collection<TaskRef> rows) {
        Map<String, Integer> out = new TreeMap<>();
        rows.forEach(r -> out.merge(r.partitionKey(), 1, Integer::sum));
        return out;
    }

    /** The single task type of these rows, or null if mixed or empty. */
    static String singleType(List<TaskRef> rows) {
        Set<String> types = new HashSet<>();
        rows.forEach(r -> types.add(r.taskType()));
        return types.size() == 1 ? types.iterator().next() : null;
    }
}

package com.palmyralabs.taskmesh.max;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.api.TaskRef;

/**
 * Orders one poll's tasks by partition weight (2026-12-01): rows are grouped by
 * partition (keeping each group's own order), a partition not yet measured is
 * capped at its probe limit, and the groups are merged by <b>smooth weighted
 * round-robin</b> — so a partition with a quarter of the weight gets a quarter of
 * the turns, spread evenly rather than bunched. The engine pushes the result into
 * its FIFO queue in this order, so workers execute in it.
 *
 * <p>Work-conserving: when a group runs out, the rest carry on. Rows left out by a
 * probe limit stay in {@code tm_in_flight} for a later poll.
 */
final class WeightedInterleave {

    /** Below this a weight is treated as this, so every partition keeps some turns. */
    private static final double MIN_WEIGHT = 0.01;

    private WeightedInterleave() {
    }

    /** The poller's ordering: weighted, and a partition not yet measured is capped at its probe limit. */
    static List<TaskRef> order(List<TaskRef> rows, PartitionWeights weights) {
        return order(rows, TaskRef::taskType, TaskRef::partitionKey, weights, true);
    }

    /**
     * Any rows, keyed by task type and partition. With {@code probe} false nothing is dropped —
     * the promoter's use: it orders a whole selection so every commit chunk is a weighted mix.
     */
    static <T> List<T> order(List<T> rows, java.util.function.Function<T, String> taskType,
            java.util.function.Function<T, String> partitionKey, PartitionWeights weights, boolean probe) {
        Map<String, Deque<T>> groups = new LinkedHashMap<>();
        for (T row : rows) {
            groups.computeIfAbsent(taskType.apply(row) + '\u0000' + partitionKey.apply(row), k -> new ArrayDeque<>())
                    .add(row);
        }
        if (groups.size() <= 1) {
            if (!probe || groups.isEmpty()) {
                return rows;
            }
        }
        List<Deque<T>> queues = new ArrayList<>(groups.size());
        List<Double> w = new ArrayList<>(groups.size());
        for (Deque<T> q : groups.values()) {
            T head = q.peekFirst();
            String type = taskType.apply(head);
            String key = partitionKey.apply(head);
            if (probe) {
                int limit = weights.probeLimit(type, key);
                while (q.size() > Math.max(1, limit)) {
                    q.pollLast();
                }
            }
            queues.add(q);
            w.add(Math.max(MIN_WEIGHT, weights.weight(type, key)));
        }
        int total = queues.stream().mapToInt(Deque::size).sum();
        List<T> out = new ArrayList<>(total);
        double[] current = new double[queues.size()];
        while (out.size() < total) {
            double sum = 0;
            int best = -1;
            for (int i = 0; i < queues.size(); i++) {
                if (queues.get(i).isEmpty()) {
                    continue;
                }
                current[i] += w.get(i);
                sum += w.get(i);
                if (best < 0 || current[i] > current[best]) {
                    best = i;
                }
            }
            current[best] -= sum;
            out.add(queues.get(best).pollFirst());
        }
        return out;
    }
}

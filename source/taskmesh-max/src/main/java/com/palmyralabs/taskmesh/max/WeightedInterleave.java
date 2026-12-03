package com.palmyralabs.taskmesh.max;

import java.util.function.Function;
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
 * partition (keeping each group's own order) and the groups are merged by
 * <b>smooth weighted round-robin</b> — so a partition with a quarter of the weight
 * gets a quarter of the turns, spread evenly rather than bunched. The engine pushes
 * the result into its FIFO queue in this order, so workers execute in it.
 *
 * <p>Nothing is dropped (2026-12-02: the probe limit for unmeasured partitions is
 * gone, they are pushed as is). Work-conserving: when a group runs out, the rest
 * carry on.
 */
final class WeightedInterleave {

    /** Below this a weight is treated as this, so every partition keeps some turns. */
    private static final double MIN_WEIGHT = 0.01;

    private WeightedInterleave() {
    }

    /** The poller's ordering of one page. */
    static List<TaskRef> order(List<TaskRef> rows, PartitionWeights weights) {
        return order(rows, TaskRef::taskType, TaskRef::partitionKey, weights);
    }

    /** Any rows keyed by task type and partition: the promoter lays out each chunk with it (2026-12-02). */
    static <T> List<T> order(List<T> rows, Function<T, String> taskType, Function<T, String> partitionKey,
                             PartitionWeights weights) {
        Map<String, Deque<T>> groups = new LinkedHashMap<>();
        for (T row : rows) {
            groups.computeIfAbsent(taskType.apply(row) + '\u0000' + partitionKey.apply(row), k -> new ArrayDeque<>())
                    .add(row);
        }
        if (groups.size() <= 1) {
            return rows;
        }
        List<Deque<T>> queues = new ArrayList<>(groups.size());
        List<Double> w = new ArrayList<>(groups.size());
        for (Deque<T> q : groups.values()) {
            T head = q.peekFirst();
            queues.add(q);
            w.add(Math.max(MIN_WEIGHT, weights.weight(taskType.apply(head), partitionKey.apply(head))));
        }
        List<T> out = new ArrayList<>(rows.size());
        double[] current = new double[queues.size()];
        while (out.size() < rows.size()) {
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

package com.palmyralabs.taskmesh.max;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Lays out one promotion chunk round-robin by partition (2026-12-02; weights removed 2026-12-05): rows are
 * grouped by task type and partition, keeping each group's own order, and the groups take turns in the order
 * they first appear. Inserted in this order, the poller's oldest-first page holds every partition in turn
 * instead of one partition's block. Nothing is dropped; when a group runs out, the rest carry on.
 */
final class PartitionInterleave {

    private PartitionInterleave() {
    }

    static <T> List<T> order(List<T> rows, Function<T, String> taskType, Function<T, String> partitionKey) {
        Map<String, Deque<T>> groups = new LinkedHashMap<>();
        for (T row : rows) {
            groups.computeIfAbsent(taskType.apply(row) + '\u0000' + partitionKey.apply(row), k -> new ArrayDeque<>())
                    .add(row);
        }
        if (groups.size() <= 1) {
            return rows;
        }
        List<Deque<T>> queues = new ArrayList<>(groups.values());
        List<T> out = new ArrayList<>(rows.size());
        while (out.size() < rows.size()) {
            for (Deque<T> q : queues) {
                T next = q.pollFirst();
                if (next != null) {
                    out.add(next);
                }
            }
        }
        return out;
    }
}

package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.api.TaskRef;

class WeightedInterleaveTest {

    private static List<TaskRef> rows(String partition, int n) {
        List<TaskRef> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            out.add(new TaskRef("T", partition + "-" + i, partition));
        }
        return out;
    }

    private static PartitionWeights weights(Map<String, Double> w, Map<String, Integer> probe) {
        return new PartitionWeights() {
            @Override
            public double weight(String taskType, String partitionKey) {
                return w.getOrDefault(partitionKey, 1.0);
            }

            @Override
            public int probeLimit(String taskType, String partitionKey) {
                return probe.getOrDefault(partitionKey, Integer.MAX_VALUE);
            }
        };
    }

    private static String partitions(List<TaskRef> refs) {
        StringBuilder sb = new StringBuilder();
        refs.forEach(r -> sb.append(r.partitionKey()));
        return sb.toString();
    }

    /** Grouped input (all A, then all B, then C) comes out spread by weight. */
    @Test
    void slowPartitionGetsFewerTurnsSpreadEvenly() {
        List<TaskRef> in = new ArrayList<>(rows("A", 8));
        in.addAll(rows("B", 8));
        in.addAll(rows("C", 8));
        List<TaskRef> out = WeightedInterleave.order(in, weights(Map.of("C", 0.25), Map.of()));

        assertEquals(24, out.size(), "nothing lost");
        String first18 = partitions(out.subList(0, 18));
        long cTurns = first18.chars().filter(c -> c == 'C').count();
        assertEquals(2, cTurns, "C has 0.25/2.25 of the weight: ~2 of the first 18 turns, got " + first18);
        assertTrue(!first18.contains("CC"), "spread, not bunched: " + first18);
        assertTrue(first18.startsWith("AB") || first18.startsWith("BA"), "healthy partitions alternate: " + first18);
    }

    @Test
    void eachPartitionKeepsItsOwnOrder() {
        List<TaskRef> in = new ArrayList<>(rows("A", 3));
        in.addAll(rows("B", 3));
        List<TaskRef> out = WeightedInterleave.order(in, weights(Map.of(), Map.of()));
        List<String> aIds = out.stream().filter(r -> r.partitionKey().equals("A")).map(TaskRef::taskId).toList();
        assertEquals(List.of("A-0", "A-1", "A-2"), aIds);
    }

    /** A partition not measured yet is capped at its probe limit; the rest stay for a later poll. */
    @Test
    void probeLimitCapsAnUnmeasuredPartition() {
        List<TaskRef> in = new ArrayList<>(rows("A", 5));
        in.addAll(rows("NEW", 10));
        List<TaskRef> out = WeightedInterleave.order(in, weights(Map.of(), Map.of("NEW", 4)));
        assertEquals(9, out.size());
        assertEquals(4, out.stream().filter(r -> r.partitionKey().equals("NEW")).count());
    }

    /** When one group runs out, the others keep going: no gaps. */
    @Test
    void workConservingWhenAGroupRunsOut() {
        List<TaskRef> in = new ArrayList<>(rows("A", 2));
        in.addAll(rows("B", 10));
        List<TaskRef> out = WeightedInterleave.order(in, weights(Map.of(), Map.of()));
        assertEquals(12, out.size());
        assertEquals("BBBBBBBB", partitions(out.subList(4, 12)));
    }
}

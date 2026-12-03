package com.palmyralabs.taskmesh.max.lane;

import java.util.List;
import java.util.Map;

/**
 * The consumer's control surface over a partitioned engine (2026-12-03).
 *
 * <p>The consumer measures health — each partition's own source latency, and the shared target's —
 * and calls {@link #apply} once per measurement cycle. The engine owns the numbers:
 * <ul>
 * <li>each partition's <b>allotment</b> moves one step per cycle: {@code GROW} only if the partition
 *     actually reached its allotment since the last cycle (so an allotment never grows on load it
 *     never carried), {@code SHRINK} never below one;</li>
 * <li>the <b>pool</b> steps towards {@code min(configured max, poolCeiling, sum of live allotments)},
 *     by {@code min(gap, ceil((gap + live partitions) / 2))} per cycle — immediately when the
 *     ceiling drops below the pool (the shared target is struggling).</li>
 * </ul>
 * On a FIFO engine every call is a no-op.
 */
public interface PartitionAllotments {

    /** The FIFO engine's: nothing to steer. */
    PartitionAllotments NONE = new PartitionAllotments() {
        @Override
        public void apply(Map<String, AllotmentDecision> decisions, int poolCeiling) {
        }

        @Override
        public void applySignals(Map<String, PartitionSignal> signals, int poolCeiling) {
        }

        @Override
        public List<PartitionSnapshot> snapshot() {
            return List.of();
        }
    };

    /**
     * One cycle: applies each partition's decision (a partition not in the map holds) and steps the
     * pool. {@code poolCeiling} is the most threads the shared target allows right now;
     * {@link Integer#MAX_VALUE} means no target-side limit.
     */
    void apply(Map<String, AllotmentDecision> decisions, int poolCeiling);

    /**
     * One cycle, steered by the lane's {@link AllotmentStepPolicy} (2026-12-03): each partition's
     * signal becomes a signed step (a partition not in the map holds), then the pool steps as in
     * {@link #apply}.
     */
    void applySignals(Map<String, PartitionSignal> signals, int poolCeiling);

    /** Every partition the queue has seen, for diagnostics. In-process only. */
    List<PartitionSnapshot> snapshot();
}

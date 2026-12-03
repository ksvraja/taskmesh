package com.palmyralabs.taskmesh.max.lane;

/**
 * Turns a partition's {@link PartitionSignal} into a signed allotment step for one cycle
 * (2026-12-03). Pluggable: {@link PartitionedLane#setStepPolicy}. The lane then applies the step
 * under its own rules — an increase only if the partition filled its allotment since the last cycle,
 * and the result clamped to {@code [min allotment, max pool]}.
 */
@FunctionalInterface
public interface AllotmentStepPolicy {

    /** Threads to add (positive), remove (negative) or 0 to hold. */
    int step(PartitionSignal signal, int allotment);

    /** The same for a named partition; a policy that keeps history per partition overrides this. */
    default int step(String partitionKey, PartitionSignal signal, int allotment) {
        return step(signal, allotment);
    }
}

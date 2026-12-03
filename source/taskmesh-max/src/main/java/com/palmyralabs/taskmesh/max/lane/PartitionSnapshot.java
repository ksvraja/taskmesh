package com.palmyralabs.taskmesh.max.lane;

/**
 * One partition's state in the partitioned queue at one moment, for diagnostics.
 *
 * @param partitionKey the partition
 * @param allotment    the most threads it may hold
 * @param active       threads running its tasks now
 * @param queued       tasks waiting in its queue
 * @param taken        tasks taken from its queue since start (monotonic)
 * @param saturated    whether it reached its allotment since the last cycle
 * @param live         whether it counts towards the pool size (took a task in the last cycles)
 */
public record PartitionSnapshot(String partitionKey, int allotment, int active, int queued, long taken,
                                boolean saturated, boolean live) {
}

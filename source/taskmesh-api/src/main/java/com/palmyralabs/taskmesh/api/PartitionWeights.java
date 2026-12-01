package com.palmyralabs.taskmesh.api;

/**
 * Relative weights of partitions (e.g. Divisions), supplied by the consumer from
 * whatever it measures (e.g. each Division's source latency). The THROTTLED
 * backlog promoter gives each partition a share of the in-flight window in
 * proportion to its weight, and the poller interleaves partitions by weight when
 * filling the in-memory queue, so a slow partition gets less work, spread out,
 * and the others get more.
 *
 * <p>Answered from memory on the promoter's and poller's threads; must never
 * block. Unknown partitions get {@code 1.0} (neutral).
 */
public interface PartitionWeights {

    /** Everyone equal — the default when the consumer supplies none (today's behaviour). */
    PartitionWeights NONE = new PartitionWeights() {
    };

    /** This partition's weight, in (0, 1]. Default 1.0. */
    default double weight(String taskType, String partitionKey) {
        return 1.0;
    }

    /**
     * At most this many tasks of the partition per poll, for a partition the
     * consumer has not measured yet (a cautious start). Default: no limit.
     */
    default int probeLimit(String taskType, String partitionKey) {
        return Integer.MAX_VALUE;
    }
}

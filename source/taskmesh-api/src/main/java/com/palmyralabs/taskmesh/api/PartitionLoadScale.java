package com.palmyralabs.taskmesh.api;

/**
 * How many times this node's load a partition carries across every node working it (2026-12-05), e.g. the cluster's
 * running tasks of the partition over this node's. The pressure engine's usage-mode detector multiplies this node's
 * fetches in flight by it, so other nodes on the same source do not read as the source's other users. Asked when a
 * block closes, on the thread that closed it: answer from memory. A non-positive or non-finite answer means 1.
 */
@FunctionalInterface
public interface PartitionLoadScale {

    /** Every node's load is this node's: a single node per partition. */
    PartitionLoadScale ONE = partitionKey -> 1;

    double scale(String partitionKey);
}

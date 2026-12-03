package com.palmyralabs.taskmesh.max.lane;

/**
 * What a consumer's health signal says about one partition this cycle (partitioned).
 */
public enum AllotmentDecision {

    /** Healthy: one more thread may be tried — applied only if the partition used all it has. */
    GROW,

    /** Keep the allotment as it is. */
    HOLD,

    /** Struggling: one thread fewer, never below one. */
    SHRINK
}

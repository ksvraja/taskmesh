package com.palmyralabs.taskmesh.max.pressure;

/** What the pressure engine steers (2026-12-04): the partitioned lane, or a fake in tests. */
public interface SteeredLane {

    /** A partition's allotment (the initial one if not seen yet). */
    int allotment(String partitionKey);

    /** A partition's running tasks. */
    int active(String partitionKey);

    /** Running tasks over every partition. */
    int activeTotal();

    int currentPool();

    int maxPool();

    int minAllotment();

    /** Applies one partition's step now: growth only if it filled its allotment, never below the floor. */
    void stepAllotment(String partitionKey, int step);

    /** The node-wide ceiling ({@link Integer#MAX_VALUE}: none); the pool is cut to it at once. */
    void setCeiling(int ceiling);

    /** Whether the partition filled its allotment (every thread running) since its last growth (2026-12-05). */
    default boolean saturated(String partitionKey) {
        return true;
    }

    /** Threads the partition could still be granted: its own cap and the pool's free room (2026-12-05). */
    default int growthRoom(String partitionKey) {
        return Integer.MAX_VALUE;
    }

    /** The timer's cycle: ages the live window and steps the pool. */
    void cycle();
}

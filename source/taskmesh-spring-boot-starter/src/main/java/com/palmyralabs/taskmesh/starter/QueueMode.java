package com.palmyralabs.taskmesh.starter;

/**
 * How a node queues work in memory and polls for it ({@code taskmesh.queue-mode}, 2026-12-03).
 *
 * <p>Tier-agnostic like {@link BacklogPromotion}: only taskmesh-max offers {@link #PARTITIONED};
 * the other tiers always run {@link #FIFO}.
 */
public enum QueueMode {

    /** The engine's built-in queue: one FIFO for every worker, one oldest-first page per poll; unsteered. The
     * starter's default, and the only mode of the simple and pro tiers. */
    FIFO,

    /**
     * taskmesh-max's partitioned lane: one queue per partition with a soft thread allotment each,
     * filled per partition by its drain rate; priority work on a separate pool of four. taskmesh-max's
     * default when {@code taskmesh.queue-mode} is not set (2026-12-05).
     */
    PARTITIONED
}

package com.palmyralabs.taskmesh.api;

import java.util.Set;

/**
 * Partitions the consumer is holding (e.g. a paused Division). Supplied by the
 * consumer — the engine has no opinion on why a partition is held. A hold means:
 * <ul>
 * <li><b>Nothing new is promoted.</b> The THROTTLED backlog promoter skips the
 * held partitions' backlog.</li>
 * <li><b>Retries are deferred, not run.</b> A task waiting to retry
 * ({@code RELEASED}) is not claimed: its {@code next_retry_at} is pushed out by
 * the same backoff interval it already had, with no counter change, and it is
 * picked up normally once the hold is lifted.</li>
 * <li><b>Everything else in flight finishes</b> — a first execution already
 * promoted, a running task, a yielded task — and the direct paths that create a
 * hot row themselves (priority execution, operator rerun) are not held: they are
 * the operator override.</li>
 * </ul>
 *
 * <p>Asked on the promoter's thread every cycle and on worker threads at claim
 * time, the latter <em>inside the claim transaction</em>. An implementation must
 * therefore answer from memory (cache what it reads, refresh it elsewhere) and
 * never block on the database. If it throws, the promoter skips that cycle and a
 * claim treats the partition as not held — a failure never stops first
 * executions, and the promoter never releases a held backlog because of it.
 *
 * <p>{@link #hasExclusions} is asked first; false (the normal case) means no
 * partition criterion at all.
 */
@FunctionalInterface
public interface PartitionHoldFilter {

    /** Nothing is held — the default when the consumer supplies no filter. */
    PartitionHoldFilter NONE = taskType -> Set.of();

    /**
     * Whether any partition is held for this task type right now. False lets the
     * engine skip the partition criterion entirely. The default derives it from
     * {@link #excludedPartitionKeys}; override it when a cheaper answer exists.
     */
    default boolean hasExclusions(String taskType) {
        Set<String> keys = excludedPartitionKeys(taskType);
        return keys != null && !keys.isEmpty();
    }

    /** Partition keys held right now. Empty = nothing held. */
    Set<String> excludedPartitionKeys(String taskType);
}

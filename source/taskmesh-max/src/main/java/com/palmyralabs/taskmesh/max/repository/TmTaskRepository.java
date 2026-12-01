package com.palmyralabs.taskmesh.max.repository;
import com.palmyralabs.taskmesh.max.entity.PartitionedTaskId;
import com.palmyralabs.taskmesh.max.entity.TaskStatus;
import com.palmyralabs.taskmesh.max.entity.TmTaskEntity;

import jakarta.persistence.LockModeType;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

/**
 * Cold ledger repository — written only at enqueue and on the terminal
 * transition; never read by query/claim/release (all of which refer to the
 * hot {@link TmInFlightRepository} exclusively). The terminal write snapshots the final
 * {@code attempt_count}/{@code retry_count}/{@code max_retries} copied from the hot row
 * (the live counters live there now) before that row is deleted.
 *
 * <p>{@code partition_key} is part of this table's PK (D32) — every identity
 * lookup/update below takes it as a parameter, both because Postgres requires
 * it in the predicate for partition pruning and because it's part of the
 * entity's {@link PartitionedTaskId}.
 */
public interface TmTaskRepository extends JpaRepository<TmTaskEntity, PartitionedTaskId> {

    /** Terminal snapshot — {@code attemptCount}/{@code retryCount}/{@code maxRetries} are copied from the hot row by the caller. */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE TmTaskEntity t SET t.status = :status, "
            + "t.attemptCount = :attemptCount, t.retryCount = :retryCount, t.maxRetries = :maxRetries, "
            + "t.reasonCode = :reasonCode, t.errorSummary = :errorSummary, t.updatedAt = :now "
            + "WHERE t.taskType = :taskType AND t.taskId = :taskId AND t.partitionKey = :partitionKey")
    int terminalUpdate(@Param("taskType") String taskType, @Param("taskId") String taskId,
                        @Param("partitionKey") String partitionKey, @Param("status") TaskStatus status,
                        @Param("attemptCount") int attemptCount, @Param("retryCount") int retryCount, @Param("maxRetries") int maxRetries,
                        @Param("reasonCode") String reasonCode, @Param("errorSummary") String errorSummary,
                        @Param("now") Instant now);

    /**
     * Pessimistic {@code SELECT … FOR UPDATE} by PK. Release takes this lock <b>first</b>, before
     * touching {@code tm_in_flight}, so release and {@code enqueue} acquire the two tables' locks
     * in the same order ({@code tm_task} → {@code tm_in_flight}) and can't deadlock.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT t FROM TmTaskEntity t WHERE t.taskType = :taskType AND t.taskId = :taskId AND t.partitionKey = :partitionKey")
    Optional<TmTaskEntity> lockByPk(@Param("taskType") String taskType, @Param("taskId") String taskId,
                                     @Param("partitionKey") String partitionKey);

    // ---- Operational/reporting queries ----

    List<TmTaskEntity> findByTaskTypeAndStatus(String taskType, TaskStatus status);

    @Query("SELECT t.status, COUNT(t) FROM TmTaskEntity t WHERE t.taskType = :taskType GROUP BY t.status")
    List<Object[]> countByTaskType(@Param("taskType") String taskType);

    /**
     * Operator-triggered rerun — unconditionally requeues regardless of current status. Pair with
     * {@code TmInFlightRepository.resetForRerun}.
     *
     * <p>Also stamps {@code promoted_at}, because {@code rerun} creates the hot row itself rather
     * than leaving it to the {@code BacklogPromoter}. Without this, rerunning a task that was
     * enqueued but never promoted leaves {@code status = QUEUED} and {@code promoted_at IS NULL}
     * <i>with a live hot row</i> — which is exactly what {@code findUnpromoted} looks for, so the
     * next promotion cycle would upsert over it and reset a claimed task to unclaimed.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE TmTaskEntity t SET t.status = com.palmyralabs.taskmesh.max.entity.TaskStatus.QUEUED, "
            + "t.promotedAt = :now, "
            + "t.updatedAt = :now WHERE t.taskType = :taskType AND t.taskId = :taskId AND t.partitionKey = :partitionKey")
    int forceRequeue(@Param("taskType") String taskType, @Param("taskId") String taskId,
                      @Param("partitionKey") String partitionKey, @Param("now") Instant now);

    // ---- JpaBacklogPromoter (throttled hot-row promotion) ----

    /**
     * Oldest still-backlogged rows first, bounded by {@code pageable}'s page
     * size — deliberately scoped by {@code taskType} only, not
     * {@code partitionKey}: promotion drains the whole backlog for a task
     * type across every partition, not one partition at a time.
     */
    @Query("SELECT t FROM TmTaskEntity t WHERE t.taskType = :taskType AND t.status = "
            + "com.palmyralabs.taskmesh.max.entity.TaskStatus.QUEUED AND t.promotedAt IS NULL "
            + "ORDER BY t.createdAt ASC")
    List<TmTaskEntity> findUnpromoted(@Param("taskType") String taskType, Pageable pageable);

    /**
     * {@link #findUnpromoted} without the partitions a {@code PartitionHoldFilter} holds back. Only
     * used when the excluded set is non-empty; on a LIST-partitioned {@code tm_task} the planner
     * prunes the excluded partitions instead of walking their backlog.
     */
    @Query("SELECT t FROM TmTaskEntity t WHERE t.taskType = :taskType AND t.status = "
            + "com.palmyralabs.taskmesh.max.entity.TaskStatus.QUEUED AND t.promotedAt IS NULL "
            + "AND t.partitionKey NOT IN :excluded ORDER BY t.createdAt ASC")
    List<TmTaskEntity> findUnpromotedExcluding(@Param("taskType") String taskType,
                                               @Param("excluded") java.util.Collection<String> excluded,
                                               Pageable pageable);

    /** Oldest unpromoted rows of the given partitions only: one weight bucket (2026-12-01). */
    @Query("SELECT t FROM TmTaskEntity t WHERE t.taskType = :taskType AND t.status = "
            + "com.palmyralabs.taskmesh.max.entity.TaskStatus.QUEUED AND t.promotedAt IS NULL "
            + "AND t.partitionKey IN :partitions ORDER BY t.createdAt ASC")
    List<TmTaskEntity> findUnpromotedIn(@Param("taskType") String taskType,
                                        @Param("partitions") java.util.Collection<String> partitions,
                                        Pageable pageable);

    /**
     * Claims a slice of the backlog for one promoter, and returns how many rows it won.
     *
     * <p>{@code AND t.promotedAt IS NULL} is what makes this a claim rather than a blind write, and
     * it is load-bearing: every node promotes on its own unsynchronised timer and
     * {@link #findUnpromoted} hands them all the <em>same</em> oldest rows. Without the guard, two
     * promoters both believe they own the slice and both insert into {@code tm_in_flight}, and the
     * loser takes a PK violation that poisons its whole transaction. With it, the second
     * transaction blocks on the winner's row locks, re-evaluates under the winner's committed
     * snapshot, and updates 0 rows — the same "0 rows affected = lost the race" contract the claim
     * UPDATE uses, so the loser simply takes the next slice on its following cycle.
     *
     * <p>The {@code now} written here doubles as the slice's marker: it carries microsecond
     * precision and is supplied by the caller, so
     * {@code TmInFlightRepository.insertPromotedSlice} can select exactly the rows this call won
     * by matching on it, without a second round trip per row.
     *
     * <p>{@code partitionKeys} is the distinct set of the slice's partition keys. It is redundant as
     * a filter — {@code taskId} already identifies the rows — and exists purely so Postgres can
     * prune: without it, a {@code tm_task} physically partitioned on {@code partition_key} probes
     * every {@code taskId} in every partition (slice size × partition count index lookups).
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE TmTaskEntity t SET t.promotedAt = :now "
            + "WHERE t.taskType = :taskType AND t.partitionKey IN :partitionKeys "
            + "AND t.taskId IN :taskIds AND t.promotedAt IS NULL")
    int stampPromoted(@Param("taskType") String taskType, @Param("partitionKeys") Collection<String> partitionKeys,
                      @Param("taskIds") List<String> taskIds, @Param("now") Instant now);
}

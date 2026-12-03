package com.palmyralabs.taskmesh.max.lane;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.IntSupplier;
import java.util.function.Predicate;

import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.engine.ExecutionLane;
import com.palmyralabs.taskmesh.max.PartitionedTaskLedger;

import lombok.extern.slf4j.Slf4j;

/**
 * The partitioned {@link ExecutionLane} (2026-12-03): {@link PartitionedExecutionQueue} as the worker
 * pool's queue, {@link PartitionedPoller} as the poll cycle, and the {@link PartitionAllotments}
 * surface the consumer steers both with.
 *
 * <p>Selected with {@code taskmesh.queue-mode: PARTITIONED}. The engine knows nothing of partitions:
 * everything partition-specific is here.
 */
@Slf4j
public final class PartitionedLane implements ExecutionLane, PartitionAllotments {

    /** A partition's allotment when first seen (and after every restart). */
    public static final int INITIAL_ALLOTMENT = 2;
    /** Seconds one task is assumed to take on one thread until a partition is measured. */
    public static final double COLD_TASK_SECONDS = 3.0;

    private final PartitionedExecutionQueue queue;
    private final PartitionedPoller poller;
    private final int maxPool;
    private final String nodeId;
    private volatile IntSupplier currentPool;
    private volatile IntConsumer resizePool;

    /**
     * @param depth         the queue's depth, per partition and in total
     * @param maxPool       the worker pool's configured ceiling
     * @param pollMinMillis the shortest delay between polls
     * @param pollMaxMillis the longest; the horizon each partition is filled for is twice this
     * @param minAllotment  the fewest threads a partition shrinks to ({@code taskmesh.partition.min-allotment})
     */
    public PartitionedLane(PartitionedTaskLedger ledger, int depth, int maxPool, long pollMinMillis,
                           long pollMaxMillis, int minAllotment, String nodeId) {
        this(new PartitionedPoller.ClaimableSource() {
            @Override
            public List<TaskRef> inPartition(Instant now, String partitionKey, int limit) {
                return ledger.pullPendingInPartition(now, partitionKey, limit);
            }

            @Override
            public List<TaskRef> excluding(Instant now, Collection<String> partitionKeys, int limit) {
                return ledger.pullPendingExcludingPartitions(now, partitionKeys, limit);
            }
        }, depth, maxPool, pollMinMillis, pollMaxMillis, minAllotment, nodeId);
    }

    PartitionedLane(PartitionedPoller.ClaimableSource source, int depth, int maxPool, long pollMinMillis,
                    long pollMaxMillis, int minAllotment, String nodeId) {
        this.maxPool = Math.max(1, maxPool);
        this.nodeId = nodeId;
        this.queue = new PartitionedExecutionQueue(depth, INITIAL_ALLOTMENT, this.maxPool, minAllotment);
        this.poller = new PartitionedPoller(queue, source, COLD_TASK_SECONDS, 2.0 * pollMaxMillis / 1000.0,
                pollMinMillis, pollMaxMillis, nodeId);
    }

    /**
     * Connects the lane to the engine's pool once the engine exists (the engine is built with the
     * lane, so this cannot be a constructor argument). Until then {@link #apply} moves allotments only.
     */
    public void bindPool(IntSupplier currentPoolSize, IntConsumer adjustPoolSize) {
        this.currentPool = currentPoolSize;
        this.resizePool = adjustPoolSize;
    }

    // ------------------------------------------------------------------ ExecutionLane

    @Override
    public BlockingQueue<Runnable> workQueue() {
        return queue;
    }

    @Override
    public boolean offer(TaskRef taskRef, Runnable dispatch) {
        return queue.offer(new PartitionedTask(taskRef, dispatch));
    }

    @Override
    public boolean acceptsDirectPush() {
        return !queue.isHalfFull();
    }

    @Override
    public long poll(Instant now, Predicate<TaskRef> submit) {
        return poller.poll(now, System.nanoTime(), submit);
    }

    @Override
    public void clear(Consumer<TaskRef> dropped) {
        queue.clearQueued().forEach(task -> dropped.accept(task.taskRef()));
    }

    // ------------------------------------------------------------------ PartitionAllotments

    @Override
    public void apply(Map<String, AllotmentDecision> decisions, int poolCeiling) {
        IntSupplier current = currentPool;
        IntConsumer resize = resizePool;
        int before = current != null ? current.getAsInt() : 0;
        int next = queue.applyCycle(decisions, poolCeiling, before, maxPool);
        if (resize != null && next != before) {
            resize.accept(next);
            log.info("taskmesh partitioned pool {} -> {} on node {} (ceiling {})", before, next, nodeId,
                    poolCeiling == Integer.MAX_VALUE ? "none" : poolCeiling);
        }
    }

    @Override
    public List<PartitionSnapshot> snapshot() {
        return queue.snapshot();
    }

    /** Workers waiting with nothing they may take. */
    public int parkedCount() {
        return queue.parkedCount();
    }
}

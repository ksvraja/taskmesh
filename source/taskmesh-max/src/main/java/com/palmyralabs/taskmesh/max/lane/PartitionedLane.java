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
public final class PartitionedLane implements ExecutionLane, com.palmyralabs.taskmesh.max.pressure.SteeredLane {

    /**
     * A partition's allotment when first seen (and after every restart), unless
     * {@code taskmesh.partition.initial-allotment} says otherwise. 4, not the floor of 2 (2026-12-03): a
     * source serves far more than 4 calls at once, and each grow step from 2 cost ~10 s of ramp.
     */
    public static final int INITIAL_ALLOTMENT = 4;
    /** Seconds one task is assumed to take on one thread until a partition is measured. */
    public static final double COLD_TASK_SECONDS = 3.0;

    private final PartitionedExecutionQueue queue;
    private final PartitionedPoller poller;
    private final PartitionedPoller.ClaimableSource source;
    private final int maxPool;
    private final String nodeId;
    private volatile IntSupplier currentPool;
    private volatile IntConsumer resizePool;
    /** The pressure engine's node-wide ceiling ({@link Integer#MAX_VALUE}: none). */
    private volatile int ceiling = Integer.MAX_VALUE;

    /**
     * @param depth         the queue's depth, per partition and in total
     * @param maxPool       the worker pool's configured ceiling
     * @param pollMinMillis the shortest delay between polls
     * @param pollMaxMillis the longest; the horizon each partition is filled for is twice this
     * @param minAllotment  the fewest threads a partition shrinks to ({@code taskmesh.partition.min-allotment})
     * @param initialAllotment a new partition's allotment ({@code taskmesh.partition.initial-allotment})
     */
    public PartitionedLane(PartitionedTaskLedger ledger, int depth, int maxPool, long pollMinMillis,
                           long pollMaxMillis, int minAllotment, int initialAllotment, String nodeId) {
        this(new PartitionedPoller.ClaimableSource() {
            @Override
            public List<TaskRef> inPartition(Instant now, String partitionKey, int limit) {
                return ledger.pullPendingInPartition(now, partitionKey, limit);
            }

            @Override
            public List<TaskRef> excluding(Instant now, Collection<String> partitionKeys, int limit) {
                return ledger.pullPendingExcludingPartitions(now, partitionKeys, limit);
            }

            @Override
            public boolean isHeld(TaskRef taskRef) {
                return ledger.isHeld(taskRef);
            }
        }, depth, maxPool, pollMinMillis, pollMaxMillis, minAllotment, initialAllotment, nodeId);
    }

    PartitionedLane(PartitionedPoller.ClaimableSource source, int depth, int maxPool, long pollMinMillis,
                    long pollMaxMillis, int minAllotment, String nodeId) {
        this(source, depth, maxPool, pollMinMillis, pollMaxMillis, minAllotment, INITIAL_ALLOTMENT, nodeId);
    }

    PartitionedLane(PartitionedPoller.ClaimableSource source, int depth, int maxPool, long pollMinMillis,
                    long pollMaxMillis, int minAllotment, int initialAllotment, String nodeId) {
        this.maxPool = Math.max(1, maxPool);
        this.nodeId = nodeId;
        this.source = source;
        this.queue = new PartitionedExecutionQueue(depth, initialAllotment, this.maxPool, minAllotment);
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
        return poll(now, submit, dropped -> { });
    }

    /**
     * Drops the queued tasks of held partitions first (2026-12-04): a partition paused after its
     * tasks were queued must not run them. They were never claimed, so nothing is charged and their
     * rows wait in the store; the poller does not pull them again while the hold lasts.
     */
    @Override
    public long poll(Instant now, Predicate<TaskRef> submit, Consumer<TaskRef> dropped) {
        List<PartitionedTask> held = queue.removeQueuedIf(source::isHeld);
        if (!held.isEmpty()) {
            held.forEach(task -> dropped.accept(task.taskRef()));
            log.info("dropped {} queued tasks of held partitions on node {}", held.size(), nodeId);
        }
        return poller.poll(now, System.nanoTime(), submit);
    }

    @Override
    public void clear(Consumer<TaskRef> dropped) {
        queue.clearQueued().forEach(task -> dropped.accept(task.taskRef()));
    }

    // ------------------------------------------------------------------ SteeredLane (2026-12-04)

    @Override
    public int allotment(String partitionKey) {
        return queue.allotment(partitionKey);
    }

    @Override
    public int active(String partitionKey) {
        return queue.active(partitionKey);
    }

    @Override
    public int activeTotal() {
        return queue.activeTotal();
    }

    @Override
    public int currentPool() {
        IntSupplier current = currentPool;
        return current != null ? current.getAsInt() : 0;
    }

    @Override
    public int maxPool() {
        return maxPool;
    }

    @Override
    public int minAllotment() {
        return queue.minAllotment();
    }

    @Override
    public void stepAllotment(String partitionKey, int step) {
        queue.stepOne(partitionKey, step, Math.min(maxPool, ceiling));
    }

    @Override
    public boolean saturated(String partitionKey) {
        return queue.saturated(partitionKey);
    }

    @Override
    public int growthRoom(String partitionKey) {
        return queue.growthRoom(partitionKey, Math.min(maxPool, ceiling));
    }

    @Override
    public void setCeiling(int ceiling) {
        this.ceiling = ceiling;
        if (ceiling < currentPool()) {
            cycle();     // a ceiling below the pool cuts it at once
        }
    }

    /** Sets the live window to about 30 s of the pressure timer's tick. */
    public void setCycleSeconds(long seconds) {
        queue.setLiveCycles((int) Math.max(1, (30 + Math.max(1, seconds) - 1) / Math.max(1, seconds)));
    }

    @Override
    public synchronized void cycle() {
        IntConsumer resize = resizePool;
        int before = currentPool();
        int c = ceiling;
        int next = queue.applyCycle(Map.of(), c, before, maxPool);
        if (resize != null && next != before) {
            resize.accept(next);
            log.info("taskmesh partitioned pool {} -> {} on node {} (ceiling {})", before, next, nodeId,
                    c == Integer.MAX_VALUE ? "none" : c);
        }
    }

    /** Every partition: allotment, running, queued, taken, live. */
    public List<PartitionSnapshot> snapshot() {
        return queue.snapshot();
    }

    /** Workers waiting with nothing they may take. */
    public int parkedCount() {
        return queue.parkedCount();
    }
}

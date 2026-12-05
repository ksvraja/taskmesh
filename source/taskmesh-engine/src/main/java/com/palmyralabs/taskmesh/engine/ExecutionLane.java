package com.palmyralabs.taskmesh.engine;

import java.time.Instant;
import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;
import java.util.function.Predicate;

import com.palmyralabs.taskmesh.api.TaskRef;

/**
 * A replacement for the engine's built-in in-memory queue and poll loop (2026-12-03), supplied by a
 * tier through {@link TaskMeshEngine.Builder#executionLane}. The engine stays agnostic of how the
 * lane orders or routes work: it installs {@link #workQueue()} as the worker pool's queue, pushes
 * every task it wants run through {@link #offer}, and lets the lane run each poll cycle.
 *
 * <p>With a lane installed, priority work ({@code execute}, {@code executePriority}) runs on a
 * separate small pool of its own and never enters the lane. Without one, the engine's original
 * FIFO queue and poller run, unchanged.
 */
public interface ExecutionLane {

    /**
     * The worker pool's work queue. Workers call {@code take()} / {@code poll(timeout)} on it and run
     * what it returns, on their own thread; the engine never adds to it except through
     * {@link #offer}.
     */
    BlockingQueue<Runnable> workQueue();

    /**
     * Queues one task to be run. {@code dispatch} is what a worker must run for it (claim, process,
     * release). False when there is no room: the task stays in the store for a later poll.
     */
    boolean offer(TaskRef taskRef, Runnable dispatch);

    /**
     * Whether {@code enqueue()} may push a new task straight into the lane, rather than leaving it
     * for the next poll.
     */
    boolean acceptsDirectPush();

    /**
     * One poll cycle: fetch claimable work and hand each task to {@code submit}, which deduplicates
     * it against work already in flight, wraps it and calls {@link #offer} — true when it was
     * queued. Returns the delay before the next cycle, in milliseconds.
     */
    long poll(Instant now, Predicate<TaskRef> submit);

    /**
     * As {@link #poll(Instant, Predicate)}, and the lane may first remove queued tasks it should no
     * longer run (a held partition's, 2026-12-04), reporting each to {@code dropped}. Their rows stay
     * claimable in the store. Default: nothing is removed.
     */
    default long poll(Instant now, Predicate<TaskRef> submit, Consumer<TaskRef> dropped) {
        return poll(now, submit);
    }

    /**
     * The engine is stopping: remove every queued task and report each to {@code dropped}. Their rows
     * stay claimable in the store, so nothing is lost.
     */
    void clear(Consumer<TaskRef> dropped);
}

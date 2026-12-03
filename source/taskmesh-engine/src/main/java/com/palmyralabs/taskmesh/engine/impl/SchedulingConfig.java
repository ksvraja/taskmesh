package com.palmyralabs.taskmesh.engine.impl;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * Worker-pool / dispatch tuning knobs. Getters/setters (for YAML/Spring
 * binding by a future taskmesh-spring-boot-starter) plus a {@link #builder()}
 * (for plain programmatic construction) — per configuration.md's dual-path
 * rule. Defaults here are engine-level fallbacks, not profile-tuned; profile
 * modules (taskmesh-profile-*) override them, per profiles.md.
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class SchedulingConfig {

    @Builder.Default
    private int workerPoolSize = 8;

    /**
     * Core pool size the worker pool actually starts at, before any
     * {@code adjustPoolSize} call. 0 (the default) means "start at {@link
     * #workerPoolSize}" — the original, unconditional-eager-start behavior,
     * unchanged for every consumer that never sets this. A positive value
     * lets a backpressure policy own the ramp-up from a small idle floor
     * instead of every node prestarting its full ceiling on day one; bounded
     * to {@code [1, workerPoolSize]} at construction, same clamp
     * {@code adjustPoolSize} already applies at runtime.
     */
    @Builder.Default
    private int initialPoolSize = 0;

    @Builder.Default
    private int queueCapacity = 100;

    /**
     * Minimum time between lease renewals of one running task. A task checkpoints
     * often (the toolkit's processor: before every document), and each renewal is
     * an UPDATE plus a commit; renewing on every checkpoint doubled the commit count
     * of a document-heavy workload for no benefit while the lease is minutes long.
     * The claim itself counts as the first renewal. 0 = renew on every checkpoint
     * (the behaviour before this setting existed). Must stay well below the lease
     * duration; the Spring starter derives half the lease by default and refuses
     * an interval at or above it.
     */
    @Builder.Default
    private long renewIntervalMillis = 0;

    @Builder.Default
    private int batchSize = 50;

    @Builder.Default
    private int queryIntervalSeconds = 5;

    /**
     * Derive the poll cadence from the rate work is actually leaving the execution queue,
     * instead of polling on a fixed {@link #queryIntervalSeconds} timer.
     *
     * <p>A fixed interval has to be sized against {@code workerPoolSize / perExecutionTime},
     * which nobody knows in advance and which changes with the workload: too long and workers
     * idle in front of a full backlog (at the old 10s default with ~44ms executions, a node ran
     * at roughly 5% of its worker capacity), too short and it hammers the database for nothing.
     * Adaptive polling measures the drain rate and comes back when the queue is about half
     * empty, so the cadence follows the workload rather than a guess.
     *
     * <p>The query size needs no separate knob: the poller already asks for
     * {@code min(remaining queue capacity, batchSize)}, so it naturally shrinks as the queue
     * fills and {@code batchSize} becomes a ceiling rather than a fixed size.
     */
    @Builder.Default
    private boolean adaptivePolling = true;

    /** Floor on the adaptive cadence — stops a deep backlog turning into a spin loop. */
    @Builder.Default
    private long pollMinMillis = 50;

    /** Ceiling on the adaptive cadence. 0 means "use {@link #queryIntervalSeconds}". */
    @Builder.Default
    private long pollMaxMillis = 0;

    /**
     * Re-poll when this fraction of the regular lane has drained. Half leaves headroom for the
     * poll itself to complete before workers run dry, without refilling so often that each
     * cycle returns a handful of rows.
     */
    @Builder.Default
    private double pollTargetDrainFraction = 0.5;

    @Builder.Default
    private int safetyNetPollSeconds = 30;

    /**
     * How long {@code stop()} waits for running tasks to reach their next checkpoint and yield
     * (2026-12-02). Sized to outlast one blocked call (a 60 s socket timeout): work still running
     * when it expires is recovered by the lease instead, with one retry charged. The process
     * manager's stop timeout must be longer, or it kills the JVM first.
     */
    @Builder.Default
    private int shutdownWaitSeconds = 60;

    /** BacklogPromoter.promote() batch size per task type, per cycle. */
    @Builder.Default
    private int backlogBatchSize = 50;

    /** BacklogPromoter.promote() poll interval. */
    @Builder.Default
    private int backlogIntervalSeconds = 5;

    /** Fixed capacity of the execution queue's priorityArray (D25). A constant for now, per that decision. */
    public static final int PRIORITY_QUEUE_CAPACITY = 5;

    /** Threads of the separate priority pool used when an ExecutionLane is installed (2026-12-03). */
    public static final int PRIORITY_POOL_SIZE = 4;

    /** How long execute()'s priority push waits for a priorityArray slot before rejecting (D25). */
    @Builder.Default
    private long priorityOfferTimeoutMillis = 2000;
}

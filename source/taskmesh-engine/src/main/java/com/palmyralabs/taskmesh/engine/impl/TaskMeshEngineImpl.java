package com.palmyralabs.taskmesh.engine.impl;

import java.util.Collection;
import com.palmyralabs.taskmesh.api.AttemptCounters;
import com.palmyralabs.taskmesh.api.ActorType;
import com.palmyralabs.taskmesh.api.AuditEvent;
import com.palmyralabs.taskmesh.api.AuditEventSink;
import com.palmyralabs.taskmesh.api.BacklogPromoter;
import com.palmyralabs.taskmesh.api.DuplicateEnqueueException;
import com.palmyralabs.taskmesh.api.ClaimCheck;
import com.palmyralabs.taskmesh.api.ClaimOutcome;
import com.palmyralabs.taskmesh.api.ClaimVerdict;
import com.palmyralabs.taskmesh.api.ClaimStrategy;
import com.palmyralabs.taskmesh.api.Classification;
import com.palmyralabs.taskmesh.api.FailureClassifier;
import com.palmyralabs.taskmesh.api.HeartbeatStrategy;
import com.palmyralabs.taskmesh.api.HistoryEvent;
import com.palmyralabs.taskmesh.api.HistoryEventType;
import com.palmyralabs.taskmesh.api.HistoryWriter;
import com.palmyralabs.taskmesh.api.Incident;
import com.palmyralabs.taskmesh.api.IncidentStore;
import com.palmyralabs.taskmesh.api.MetricsReporter;
import com.palmyralabs.taskmesh.api.NodeInfoProvider;
import com.palmyralabs.taskmesh.api.PauseController;
import com.palmyralabs.taskmesh.api.PayloadProvider;
import com.palmyralabs.taskmesh.api.PayloadProviderFactory;
import com.palmyralabs.taskmesh.api.ProcessorRegistry;
import com.palmyralabs.taskmesh.api.ReleaseOutcome;
import com.palmyralabs.taskmesh.api.ReleaseRequest;
import com.palmyralabs.taskmesh.api.RetryPolicy;
import com.palmyralabs.taskmesh.api.TaskLedger;
import com.palmyralabs.taskmesh.api.TaskProcessor;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.api.TransactionRunner;
import com.palmyralabs.taskmesh.api.TerminalOutcome;
import com.palmyralabs.taskmesh.api.TerminalDisposition;
import com.palmyralabs.taskmesh.api.TimeoutPolicy;
import com.palmyralabs.taskmesh.engine.ExecutionLane;
import com.palmyralabs.taskmesh.engine.TaskMeshEngine;
import com.palmyralabs.taskmesh.exception.TaskInterruptedException;

import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The driving implementation (D8/module-layout.md) of {@link TaskMeshEngine}:
 * feeder, claim loop, dispatcher, worker pool. Wires the -api interfaces
 * together; has no idea what any TaskProcessor actually does, and never
 * branches on deployment topology (single-node vs multi-node is entirely a
 * ClaimStrategy/HeartbeatStrategy/TaskLedger implementation concern).
 *
 * <p>Construct via {@link TaskMeshEngine#builder()}, not this class's
 * constructor directly — the constructor is public only because {@code impl}
 * is a separate package from {@link TaskMeshEngine} itself (D-something:
 * "TaskMeshEngine as interface, TaskMeshEngineImpl as implementation, all
 * implementation classes under impl").
 *
 * <p>Owns three producer-facing entry points into the execution queue
 * (D25): {@link #enqueue}, the engine-internal poller ({@code submit}), and
 * {@link #execute}. See {@link FifoPriorityQueueImpl} for the queue itself
 * and {@link InFlightSet} for the cross-producer dedup guard (D26).
 */
@Slf4j
public class TaskMeshEngineImpl implements TaskMeshEngine {

    private final NodeInfoProvider nodeInfoProvider;
    private final ProcessorRegistry processorRegistry;
    private final List<String> taskTypes;
    private final ClaimStrategy claimStrategy;
    private final HeartbeatStrategy heartbeatStrategy;
    private final TaskLedger taskLedger;
    private final BacklogPromoter backlogPromoter;
    private final FailureClassifier failureClassifier;
    private final PauseController pauseController;
    private final HistoryWriter historyWriter;
    private final AuditEventSink auditEventSink;
    private final IncidentStore incidentStore;
    private final MetricsReporter metricsReporter;
    private final TimeoutPolicy timeoutPolicy;
    private final PayloadProviderFactory payloadProviderFactory;
    private final SchedulingConfig schedulingConfig;
    private final TransactionRunner transactionRunner;

    /** The application's say over each claimed task before it runs (2026-12-04); NONE runs everything. */
    private volatile ClaimCheck claimCheck = ClaimCheck.NONE;
    /** Receives every task's pressure readings (2026-12-04). */
    private volatile com.palmyralabs.taskmesh.api.PressureSink pressureSink =
            com.palmyralabs.taskmesh.api.PressureSink.NONE;
    /** Gives the earliest a held task may be claimed again: the retry policy's first backoff. */
    private volatile RetryPolicy holdFloorPolicy;

    private final FifoPriorityQueueImpl executionQueue;
    private final ThreadPoolExecutor workerPool;
    /**
     * A tier's replacement for {@link #executionQueue} and the built-in poller (2026-12-03); null
     * means the built-in FIFO path. With a lane, priority work runs on {@link #priorityPool}.
     */
    private final ExecutionLane lane;
    /** Priority work when a lane is installed: its own small pool, never entering the lane. */
    private final ThreadPoolExecutor priorityPool;
    private final LinkedBlockingQueue<Runnable> priorityQueue;
    private final InFlightSet inFlightSet = new InFlightSet();
    private final ScheduledExecutorService pollerScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "taskmesh-poller");
        thread.setDaemon(true);
        return thread;
    });
    private final ScheduledExecutorService backlogScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "taskmesh-backlog-promoter");
        thread.setDaemon(true);
        return thread;
    });

    // Guards workerPool's core/max resize pair (D30) so a shrink and a grow
    // racing each other can't leave core > max mid-flight.
    private final Object poolResizeLock = new Object();

    private volatile boolean shutdownRequested = false;
    private final AtomicReference<Status> status = new AtomicReference<>(Status.STOPPED);

    /** Incremented as each queued task is picked up by a worker — the queue's consumption signal. */
    private final AtomicLong queueConsumed = new AtomicLong();
    /** When the poller runs next; policy lives in {@link PollCadence}, this class only obeys it. */
    private final PollCadence pollCadence;

    public TaskMeshEngineImpl(NodeInfoProvider nodeInfoProvider, ProcessorRegistry processorRegistry,
                               List<String> taskTypes, ClaimStrategy claimStrategy, HeartbeatStrategy heartbeatStrategy,
                               TaskLedger taskLedger, BacklogPromoter backlogPromoter, FailureClassifier failureClassifier,
                               PauseController pauseController,
                               HistoryWriter historyWriter, AuditEventSink auditEventSink, IncidentStore incidentStore,
                               MetricsReporter metricsReporter, TimeoutPolicy timeoutPolicy,
                               PayloadProviderFactory payloadProviderFactory, SchedulingConfig schedulingConfig,
                               TransactionRunner transactionRunner) {
        this(nodeInfoProvider, processorRegistry, taskTypes, claimStrategy, heartbeatStrategy, taskLedger,
                backlogPromoter, failureClassifier, pauseController, historyWriter, auditEventSink, incidentStore,
                metricsReporter, timeoutPolicy, payloadProviderFactory, schedulingConfig, transactionRunner, null);
    }

    /** As above, with a tier's {@link ExecutionLane} in place of the built-in queue and poller (may be null). */
    public TaskMeshEngineImpl(NodeInfoProvider nodeInfoProvider, ProcessorRegistry processorRegistry,
                               List<String> taskTypes, ClaimStrategy claimStrategy, HeartbeatStrategy heartbeatStrategy,
                               TaskLedger taskLedger, BacklogPromoter backlogPromoter, FailureClassifier failureClassifier,
                               PauseController pauseController,
                               HistoryWriter historyWriter, AuditEventSink auditEventSink, IncidentStore incidentStore,
                               MetricsReporter metricsReporter, TimeoutPolicy timeoutPolicy,
                               PayloadProviderFactory payloadProviderFactory, SchedulingConfig schedulingConfig,
                               TransactionRunner transactionRunner, ExecutionLane lane) {
        this.lane = lane;
        this.nodeInfoProvider = nodeInfoProvider;
        this.processorRegistry = processorRegistry;
        this.taskTypes = taskTypes;
        this.claimStrategy = claimStrategy;
        this.heartbeatStrategy = heartbeatStrategy;
        this.taskLedger = taskLedger;
        this.backlogPromoter = backlogPromoter;
        this.failureClassifier = failureClassifier;
        this.pauseController = pauseController;
        this.historyWriter = historyWriter;
        this.auditEventSink = auditEventSink;
        this.incidentStore = incidentStore;
        this.metricsReporter = metricsReporter;
        this.timeoutPolicy = timeoutPolicy;
        this.payloadProviderFactory = payloadProviderFactory;
        this.schedulingConfig = schedulingConfig;
        this.transactionRunner = transactionRunner;

        int regularCapacity = Math.max(1, schedulingConfig.getQueueCapacity() - SchedulingConfig.PRIORITY_QUEUE_CAPACITY);
        this.executionQueue = new FifoPriorityQueueImpl(SchedulingConfig.PRIORITY_QUEUE_CAPACITY, regularCapacity);
        this.pollCadence = new PollCadence(schedulingConfig, regularCapacity, nodeInfoProvider.nodeId());
        this.workerPool = buildWorkerPool();
        if (lane != null) {
            this.priorityQueue = new LinkedBlockingQueue<>(SchedulingConfig.PRIORITY_QUEUE_CAPACITY);
            this.priorityPool = buildPriorityPool(priorityQueue);
        } else {
            this.priorityQueue = null;
            this.priorityPool = null;
        }
    }

    /**
     * With a lane, priority work gets its own fixed pool of {@link SchedulingConfig#PRIORITY_POOL_SIZE}
     * threads (2026-12-03), so it neither waits behind the lane's routing nor counts against it.
     */
    private ThreadPoolExecutor buildPriorityPool(LinkedBlockingQueue<Runnable> queue) {
        AtomicInteger threadCount = new AtomicInteger();
        int size = SchedulingConfig.PRIORITY_POOL_SIZE;
        ThreadPoolExecutor executor = new ThreadPoolExecutor(size, size, 60L, TimeUnit.SECONDS, queue,
                runnable -> {
                    Thread thread = new Thread(runnable,
                            "taskmesh-" + nodeInfoProvider.nodeId() + "-priority-" + threadCount.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
        executor.prestartAllCoreThreads();   // pushes go straight into the queue, as for the main pool
        return executor;
    }

    private ThreadPoolExecutor buildWorkerPool() {
        AtomicInteger threadCount = new AtomicInteger();
        int ceiling = schedulingConfig.getWorkerPoolSize();
        int configuredInitial = schedulingConfig.getInitialPoolSize();
        // 0 means "start at the ceiling" — the original behavior, unchanged
        // for every consumer that never sets initialPoolSize. Clamped to
        // [1, ceiling], the same bound adjustPoolSize applies at runtime.
        int initial = configuredInitial <= 0 ? ceiling : Math.max(1, Math.min(configuredInitial, ceiling));
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                initial, ceiling, 60L, TimeUnit.SECONDS, lane != null ? lane.workQueue() : executionQueue,
                runnable -> {
                    Thread thread = new Thread(runnable,
                            "taskmesh-" + nodeInfoProvider.nodeId() + "-worker-" + threadCount.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
        // Workers are the queue's only consumers, and enqueue()/execute() push
        // directly into the queue (bypassing executor.execute()) — they must
        // already be alive to pick anything up.
        executor.prestartAllCoreThreads();
        return executor;
    }

    /**
     * Installs the application's {@link ClaimCheck} (null restores {@link ClaimCheck#NONE}) and the
     * retry policy whose first backoff is the shortest hold (null: {@link #FALLBACK_HOLD_FLOOR}).
     */
    public void setClaimCheck(ClaimCheck claimCheck, RetryPolicy holdFloorPolicy) {
        this.claimCheck = claimCheck == null ? ClaimCheck.NONE : claimCheck;
        this.holdFloorPolicy = holdFloorPolicy;
    }

    /** Installs the sink for every task's pressure readings (null restores the no-op sink). */
    public void setPressureSink(com.palmyralabs.taskmesh.api.PressureSink sink) {
        this.pressureSink = sink == null ? com.palmyralabs.taskmesh.api.PressureSink.NONE : sink;
    }

    /** Phase 0 — startup. */
    @Override
    public void start() {
        shutdownRequested = false;
        status.set(Status.RUNNING);
        // Before the log line below, which reads isPauseRequested(): implementations that poll a
        // backing store (JpaPauseController) only populate their cache once started.
        pauseController.start();
        log.info("taskmesh engine starting, nodeId={}, clusterPaused={}",
                nodeInfoProvider.nodeId(), pauseController.isPauseRequested());
        long intervalMillis = TimeUnit.SECONDS.toMillis(schedulingConfig.getQueryIntervalSeconds());
        if (lane != null) {
            pollerScheduler.schedule(this::lanePollCycle, 0, TimeUnit.MILLISECONDS);
        } else if (schedulingConfig.isAdaptivePolling()) {
            // Self-rescheduling rather than scheduleWithFixedDelay, which cannot vary its delay.
            pollCadence.reset(queueConsumed.get(), System.nanoTime());
            pollerScheduler.schedule(this::adaptivePollCycle, 0, TimeUnit.MILLISECONDS);
        } else {
            pollerScheduler.scheduleWithFixedDelay(guarded("poller", this::pollOnce), 0, intervalMillis, TimeUnit.MILLISECONDS);
        }
        long backlogIntervalMillis = TimeUnit.SECONDS.toMillis(schedulingConfig.getBacklogIntervalSeconds());
        backlogScheduler.scheduleWithFixedDelay(guarded("backlog promoter", this::promoteBacklogOnce),
                0, backlogIntervalMillis, TimeUnit.MILLISECONDS);
    }

    @Override
    public void stop() {
        log.info("taskmesh engine stopping, nodeId={}", nodeInfoProvider.nodeId());
        shutdownRequested = true;
        status.set(Status.DRAINING);
        pollerScheduler.shutdownNow();
        backlogScheduler.shutdownNow();
        if (lane != null) {
            // Queued, unclaimed work is dropped rather than run: its rows stay claimable in the
            // store. Without this, a lane that holds work no worker may take (a partition at its
            // limit) would keep its workers waiting until the shutdown wait expires.
            lane.clear(inFlightSet::remove);
            priorityPool.shutdown();
        }
        workerPool.shutdown();
        try {
            // Running tasks yield at their next checkpoint; the wait covers one blocked call.
            if (!workerPool.awaitTermination(schedulingConfig.getShutdownWaitSeconds(), TimeUnit.SECONDS)) {
                log.warn("taskmesh engine stopping with tasks still running after {} s; their leases will "
                        + "recover them", schedulingConfig.getShutdownWaitSeconds());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            pauseController.stop();
            status.set(Status.STOPPED);
        }
    }

    @Override
    public Status getStatus() {
        return status.get();
    }

    /**
     * Runtime worker-pool resize (D30) — bounded to {@code [1, the pool size the
     * engine was built with]}: callers can throttle down and recover, never scale
     * past the originally configured ceiling. Backpressure policy (when/why to
     * resize) is entirely the caller's concern; the engine just resizes.
     */
    @Override
    public void adjustPoolSize(int size) {
        int ceiling = schedulingConfig.getWorkerPoolSize();
        int bounded = Math.max(1, Math.min(size, ceiling));
        synchronized (poolResizeLock) {
            int current = workerPool.getCorePoolSize();
            if (bounded == current) {
                return;
            }
            if (bounded > current) {
                workerPool.setMaximumPoolSize(bounded);
                workerPool.setCorePoolSize(bounded);
                // setCorePoolSize starts at most as many threads as the queue holds at this
                // instant, and none once it is empty. Work is pushed into the queue directly
                // (never through execute()), so a thread not started here would never start:
                // the pool would sit below its size for good (bench, 2026-12-03: pool 38,
                // 32 live workers, partitions stuck below their allotments).
                workerPool.prestartAllCoreThreads();
            } else {
                workerPool.setCorePoolSize(bounded);
                workerPool.setMaximumPoolSize(bounded);
            }
            log.info("taskmesh engine worker pool resized {} -> {}, nodeId={}", current, bounded, nodeInfoProvider.nodeId());
        }
    }

    @Override
    public int currentPoolSize() {
        return workerPool.getCorePoolSize();
    }

    @Override
    public int queuedTaskCount() {
        return lane != null ? lane.workQueue().size() + priorityQueue.size() : executionQueue.size();
    }

    @Override
    public int activeTaskCount() {
        return workerPool.getActiveCount() + (priorityPool != null ? priorityPool.getActiveCount() : 0);
    }

    /** Operator-triggered pause — the one case AuditEventSink is written to (never for routine transitions). */
    @Override
    public void pause(String performedBy) {
        pauseController.requestPause();
        auditEventSink.record(new AuditEvent("PAUSE_REQUESTED", null, ActorType.APPLICATION_USER,
                performedBy, "Cluster pause requested", Instant.now()));
    }

    @Override
    public void resume(String performedBy) {
        pauseController.resume();
        auditEventSink.record(new AuditEvent("RESUME_REQUESTED", null, ActorType.APPLICATION_USER,
                performedBy, "Cluster resume requested", Instant.now()));
    }

    @Override
    public void rerun(TaskRef taskRef, String performedBy) {
        taskLedger.rerun(taskRef);
        incidentStore.resolve(taskRef, performedBy);
        auditEventSink.record(new AuditEvent("TASK_RERUN", taskRef, ActorType.APPLICATION_USER,
                performedBy, "Task manually requeued for rerun", Instant.now()));
        // Best-effort immediate pickup on this node (same fast-path as execute()); the poller is the safety net.
        if (inFlightSet.add(taskRef)) {
            boolean pushed = offerRegular(taskRef);
            if (!pushed) {
                inFlightSet.remove(taskRef);
            }
        }
    }

    /** The regular push of every producer: the lane when one is installed, else the FIFO regular lane. */
    private boolean offerRegular(TaskRef taskRef) {
        return lane != null ? lane.offer(taskRef, dispatchTask(taskRef))
                : executionQueue.offerRegular(dispatchTask(taskRef));
    }

    @Override
    public void resolveIncident(TaskRef taskRef, String performedBy) {
        incidentStore.resolve(taskRef, performedBy);
        auditEventSink.record(new AuditEvent("INCIDENT_RESOLVED", taskRef, ActorType.APPLICATION_USER,
                performedBy, "Incident manually resolved", Instant.now()));
    }

    /**
     * Plain enqueue — external API. Persists via {@link TaskLedger#enqueue}
     * unconditionally; additionally pushes into the execution queue's
     * regularArray only if it isn't already past half capacity (D25,
     * crownshaft's {@code isHalfFull()}/{@code canEnqueue()} pattern). If
     * the gate fails, or another producer already has this ref in flight,
     * the row is still durable — the poller picks it up on its next cycle.
     */
    @Override
    public void enqueue(TaskRef taskRef) {
        persist(taskRef);
        if (lane != null ? !lane.acceptsDirectPush() : executionQueue.isRegularHalfFull()) {
            return;
        }
        if (!inFlightSet.add(taskRef)) {
            return;
        }
        boolean pushed = offerRegular(taskRef);
        if (!pushed) {
            inFlightSet.remove(taskRef);
        }
    }

    /**
     * Priority entry point — external API. Persists (same durability
     * guarantee as {@link #enqueue}) and pushes directly into the execution
     * queue's priorityArray, waiting up to {@code priorityOfferTimeoutMillis}
     * for a slot. On timeout, the immediate push is rejected — not the
     * whole call — the row is already durable, so nothing is lost; the
     * poller remains the safety net (D25).
     */
    @Override
    public void execute(TaskRef taskRef) {
        // Same hook as enqueue() — note a throttling BacklogPromoter that defers
        // hot-row creation here also defers priority-path claimability, since
        // claim() operates on tm_in_flight; that tradeoff belongs to the
        // BacklogPromoter implementation, not this call site.
        persist(taskRef);
        offerToPriorityLane(taskRef);
    }

    /**
     * One transaction for the whole list: the ledger's cold rows and the
     * promoter's {@code onEnqueue} hook, exactly as {@link #persist} does for
     * one task. A lost insert race inside the batch marks the transaction
     * rollback-only, so on {@link DuplicateEnqueueException} the batch is
     * re-done task by task through {@link #persist}, which tolerates the race
     * per task. No execution-queue push: the poller / promoter picks the tasks
     * up.
     */
    @Override
    public void enqueueAll(Collection<TaskRef> taskRefs) {
        if (taskRefs.isEmpty()) {
            return;
        }
        String nodeId = nodeInfoProvider.nodeId();
        try {
            transactionRunner.call(() -> {
                for (TaskRef taskRef : taskRefs) {
                    taskLedger.enqueue(taskRef);
                    backlogPromoter.onEnqueue(taskRef, nodeId);
                }
                return null;
            });
        } catch (DuplicateEnqueueException e) {
            log.debug("Bulk enqueue of {} tasks lost a race on {}; re-doing them one by one", taskRefs.size(),
                    e.getMessage());
            taskRefs.forEach(this::persist);
        }
    }

    /**
     * {@link #execute} with the hot row created immediately — see the
     * interface javadoc. The promoter decides how ({@code onPriorityEnqueue});
     * a non-throttling promoter already creates it in {@code onEnqueue}.
     */
    @Override
    public void executePriority(TaskRef taskRef) {
        try {
            transactionRunner.call(() -> {
                taskLedger.enqueue(taskRef);
                backlogPromoter.onPriorityEnqueue(taskRef, nodeInfoProvider.nodeId());
                return null;
            });
        } catch (DuplicateEnqueueException e) {
            log.debug("Concurrent enqueue of {} lost the race; the other caller's rows stand", taskRef);
        }
        offerToPriorityLane(taskRef);
    }

    private void offerToPriorityLane(TaskRef taskRef) {
        if (!inFlightSet.add(taskRef)) {
            return;
        }
        boolean pushed;
        try {
            pushed = lane != null
                    ? priorityQueue.offer(dispatchTask(taskRef),
                            schedulingConfig.getPriorityOfferTimeoutMillis(), TimeUnit.MILLISECONDS)
                    : executionQueue.offerPriority(dispatchTask(taskRef),
                            schedulingConfig.getPriorityOfferTimeoutMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pushed = false;
        }
        if (!pushed) {
            inFlightSet.remove(taskRef);
            log.warn("{} priorityArray full — falling back to poller pickup", taskRef);
        }
    }

    /** The poller — engine-owned timer now drives TaskLedger.pullPending (D22), not a self-scheduled SchedulingStrategy. */
    private void pollOnce() {
        if (pauseController.isPauseRequested()) {
            return; // paused — the poller stops claiming new work (in-flight tasks still finish).
        }
        // Pagination is PollCadence's call, not batchSize's: it is bounded to a hard
        // 16..512 so a misconfigured batch can neither trickle nor hold a huge query open.
        int available = pollCadence.pageSize(executionQueue.regularRemainingCapacity(), schedulingConfig.getBatchSize());
        if (available <= 0) {
            return;
        }
        // One query for the whole node, ordered by next_retry_at — not one per task type. Querying
        // per type made the ordering FIFO only *within* a type, so a task queued an hour ago waited
        // behind one queued a second ago of a different type; worse, the queue capacity is shared
        // and consumed in taskTypes order, so the first type could take the entire cycle and starve
        // the rest. Registration order is not a priority scheme.
        List<TaskRef> pending = taskLedger.pullPending(Instant.now(), available);
        for (TaskRef taskRef : pending) {
            // The type filter moved off the query and to here. Without it a node could claim a type
            // it has no processor for, and the D7 path would open a NO_PROCESSOR incident and fail
            // the task terminally — destroying work another node was equipped to run. Skipping is
            // exactly what the old per-type query did implicitly: a type this node cannot handle is
            // simply never picked up by it.
            if (!processorRegistry.isRegistered(taskRef.taskType())) {
                continue;
            }
            submitFromPoller(taskRef);
        }
    }

    /**
     * Wraps a scheduled task so a throw cannot silently retire it.
     *
     * <p>{@code scheduleWithFixedDelay} cancels all future executions the first time its task
     * throws, and the thread factory installs no handler — so a single transient DB error would
     * stop this node polling or promoting for the life of the JVM, with nothing logged and the node
     * still looking healthy. Observed for real: two of three nodes' promoters died on one
     * duplicate-key collision and never ran again, and the only symptom was a slow queue.
     */
    private Runnable guarded(String what, Runnable task) {
        return () -> {
            try {
                task.run();
            } catch (Exception e) {
                // Swallowed deliberately — the next cycle is a fresh attempt, and losing the
                // schedule is far worse than losing one cycle. Loud, per runtime-flow.md: whatever
                // made this fail is a real fault, not routine contention.
                log.error("taskmesh {} cycle failed on node {}; the schedule continues and will retry next cycle",
                        what, nodeInfoProvider.nodeId(), e);
            } catch (Error e) {
                log.error("taskmesh {} cycle hit a JVM-level error on node {}; the schedule is being abandoned",
                        what, nodeInfoProvider.nodeId(), e);
                throw e;   // OOM/NoClassDefFound is not something a retry fixes
            }
        };
    }

    /**
     * One adaptive poll, then re-arms itself at a delay derived from how fast work is actually
     * leaving the queue. {@code guarded} keeps a failed cycle from killing the loop, exactly as
     * the fixed-interval path relies on it.
     */
    private void adaptivePollCycle() {
        guarded("poller", this::pollOnce).run();
        long delay = pollCadence.nextDelayMillis(queueConsumed.get(), System.nanoTime());
        if (shutdownRequested) {
            return;
        }
        try {
            pollerScheduler.schedule(this::adaptivePollCycle, delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException stopping) {
            // stop() shut the scheduler between the check above and this submit — nothing to do.
        }
    }

    /**
     * One lane poll cycle (2026-12-03), then re-arms itself at the delay the lane asks for. The lane
     * decides what to fetch and how to route it; the engine keeps the pause check, the task-type
     * filter and the in-flight dedup, exactly as for its own poller.
     */
    private void lanePollCycle() {
        long[] delay = { schedulingConfig.getQueryIntervalSeconds() * 1000L };
        guarded("poller", () -> {
            if (pauseController.isPauseRequested()) {
                return;
            }
            delay[0] = lane.poll(Instant.now(), this::submitToLane, inFlightSet::remove);
        }).run();
        if (shutdownRequested) {
            return;
        }
        try {
            pollerScheduler.schedule(this::lanePollCycle, Math.max(1, delay[0]), TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException stopping) {
            // stop() shut the scheduler between the check above and this submit — nothing to do.
        }
    }

    /** The lane's submit callback: registered types only, deduplicated, then into the lane. */
    private boolean submitToLane(TaskRef taskRef) {
        if (!processorRegistry.isRegistered(taskRef.taskType())) {
            return false;
        }
        if (!inFlightSet.add(taskRef)) {
            return false;
        }
        boolean pushed = lane.offer(taskRef, dispatchTask(taskRef));
        if (!pushed) {
            inFlightSet.remove(taskRef);
        }
        return pushed;
    }

    /** Periodic hot-row promotion — a no-op call for NoopBacklogPromoter, real work for a throttling implementation. */
    private void promoteBacklogOnce() {
        // Paused: do not promote either. Promotion is upstream of claiming, so letting it run while
        // the cluster is paused would keep filling tm_in_flight from a backlog nobody is draining —
        // for a throttling promoter that is the one thing its in-flight window exists to prevent,
        // and the window would be full of stale reservations by the time work resumes. Mirrors the
        // check pollOnce() opens with; a task left in tm_task is picked up on the next cycle after
        // resume, exactly like one left QUEUED in tm_in_flight.
        if (pauseController.isPauseRequested()) {
            return;
        }
        for (String taskType : taskTypes) {
            backlogPromoter.promote(taskType, Instant.now(), schedulingConfig.getBacklogBatchSize());
        }
    }

    private void submitFromPoller(TaskRef taskRef) {
        if (!inFlightSet.add(taskRef)) {
            return;
        }
        boolean pushed = executionQueue.offerFromPoller(dispatchTask(taskRef));
        if (!pushed) {
            inFlightSet.remove(taskRef);
        }
    }

    private Runnable dispatchTask(TaskRef taskRef) {
        return () -> {
            // Counted here, at pickup rather than completion: this is the queue's consumption
            // rate, which is what the poller has to keep ahead of.
            queueConsumed.incrementAndGet();
            try {
                attempt(taskRef);
            } finally {
                inFlightSet.remove(taskRef);
            }
        };
    }

    /** Reason code for a task terminated at claim time because its budget was already spent (D33). */
    private static final String RETRY_BUDGET_EXHAUSTED = "RETRY_BUDGET_EXHAUSTED";
    /** Reason code of a confirmed yield (2026-12-02); the processor's message travels as the summary. */
    private static final String YIELDED = "YIELDED";
    /** Reason code of a task a {@link ClaimCheck} held (2026-12-04). */
    private static final String HELD = "HELD";
    /** Reason code of a task a {@link ClaimCheck} cancelled (2026-12-04). */
    static final String CANCELLED = "CANCELLED";
    /** The shortest hold when no retry policy was given to measure it by. */
    static final java.time.Duration FALLBACK_HOLD_FLOOR = java.time.Duration.ofMinutes(1);

    /**
     * One execution of one task: claim, then run, then record the outcome. Each scenario is its own
     * method below — terminated at claim, no processor, completed, yielded, failed, ownership lost,
     * JVM error.
     */
    private void attempt(TaskRef taskRef) {
        // Paused: do not claim — the row stays QUEUED for pickup on resume (also covers the
        // enqueue()/execute() fast path, which reaches here without the poller).
        if (pauseController.isPauseRequested()) {
            return;
        }
        // ClaimStrategy opens no transaction of its own: a claim that turns out terminal (D33) commits
        // its terminal write and the consumer's onTerminal together, inside ours.
        ClaimOutcome claimOutcome = claimAndNotify(taskRef);
        if (claimOutcome == ClaimOutcome.LOST) {
            return; // silent and normal
        }
        // Read off the row, not an engine-local counter: survives restarts, agrees across nodes.
        AttemptCounters counters = taskLedger.counters(taskRef);
        if (claimOutcome == ClaimOutcome.EXHAUSTED) {
            terminatedAtClaim(taskRef, counters);
            return;
        }
        metricsReporter.taskClaimed(taskRef.taskType());
        if (!processorRegistry.isRegistered(taskRef.taskType())) {
            noProcessor(taskRef, counters);
            return;
        }
        execute(taskRef, counters, processorRegistry.lookup(taskRef.taskType()));
    }

    /**
     * D33: the retry budget is spent at claim, so a task whose previous execution died without
     * releasing is terminated here. The ledger has already written the FAILED snapshot and removed
     * the hot row; what remains is the bookkeeping a release-side exhaustion does. Never silent.
     */
    private void terminatedAtClaim(TaskRef taskRef, AttemptCounters counters) {
        log.warn("Task {} terminated at claim: retry budget exhausted with no reported outcome "
                + "(attempt {}, retry {}) — the previous execution's node died or lost its lease",
                taskRef, counters.attemptCount(), counters.retryCount());
        incidentStore.open(new Incident(taskRef, RETRY_BUDGET_EXHAUSTED,
                "Retry budget exhausted with no reported outcome — the previous execution's node "
                        + "lost its lease or died without releasing", Instant.now()));
        history(taskRef, counters, HistoryEventType.FAILED, RETRY_BUDGET_EXHAUSTED);
        metricsReporter.taskFailed(taskRef.taskType(), RETRY_BUDGET_EXHAUSTED);
    }

    /** D7: an unregistered task type fails loudly, without burning a retry. */
    private void noProcessor(TaskRef taskRef, AttemptCounters counters) {
        incidentStore.open(new Incident(taskRef, "NO_PROCESSOR",
                "No TaskProcessor registered for task type '" + taskRef.taskType() + "'", Instant.now()));
        claimStrategy.release(taskRef, ReleaseRequest.failedTerminal("NO_PROCESSOR", "No TaskProcessor registered"));
        history(taskRef, counters, HistoryEventType.FAILED, "NO_PROCESSOR");
    }

    /** Runs the processor and routes its outcome. */
    private void execute(TaskRef taskRef, AttemptCounters counters, TaskProcessor processor) {
        Duration timeout = timeoutPolicy.timeoutFor(taskRef.taskType());
        Instant deadline = Instant.now().plus(timeout);
        DefaultTaskContext ctx = new DefaultTaskContext(taskRef, counters,
                payloadProviderFactory.getProvider(taskRef.taskType()), heartbeatStrategy, pauseController,
                () -> shutdownRequested, transactionRunner, schedulingConfig.getRenewIntervalMillis());
        ctx.setPressureSink(pressureSink);
        ClaimCheck check = claimCheck;
        if (check != ClaimCheck.NONE) {
            switch (verdict(check, ctx)) {
                case HOLD -> {
                    hold(taskRef, counters, check, processor, ctx);
                    return;
                }
                case CANCEL -> {
                    cancel(taskRef, counters, processor, ctx);
                    return;
                }
                case CONTINUE -> {
                }
            }
        }
        history(taskRef, counters, HistoryEventType.STARTED, null);
        Instant startedAt = Instant.now();
        try {
            // onStart in its own short transaction, before any work: a consumer projection learns the
            // task is alive (an operator re-run included). A throw takes the ordinary failure path.
            transactionRunner.call(() -> {
                processor.onStart(ctx);
                return null;
            });
            processor.process(ctx);
            if (!ctx.isOwnershipValid()) {
                ownershipLost(taskRef, counters, null);
                return;
            }
            if (Instant.now().isAfter(deadline)) {
                // Detection only, not preemption.
                incidentStore.open(new Incident(taskRef, "TIMEOUT_EXCEEDED",
                        "Task exceeded its declared timeout of " + timeout, Instant.now()));
            }
            completed(taskRef, counters, processor, ctx, startedAt);
        } catch (Exception failure) {
            if (!ctx.isOwnershipValid()) {
                ownershipLost(taskRef, counters, summarize(failure));
            } else if (isConfirmedYield(taskRef, failure)) {
                yieldWork(taskRef, counters, failure, processor, ctx);
            } else {
                handleFailure(taskRef, counters, failure, processor, ctx);
            }
        } catch (Error error) {
            jvmError(taskRef, counters, error, processor, ctx);
            throw error; // cleanup done — let it surface on the worker thread
        }
    }

    /** The check's verdict; a throwing or null answer runs the task (a broken check never stops work). */
    private ClaimVerdict verdict(ClaimCheck check, DefaultTaskContext ctx) {
        try {
            ClaimVerdict verdict = check.check(ctx);
            return verdict == null ? ClaimVerdict.CONTINUE : verdict;
        } catch (RuntimeException e) {
            log.warn("ClaimCheck failed for {}; running it", ctx.taskRef(), e);
            return ClaimVerdict.CONTINUE;
        }
    }

    /**
     * HOLD (2026-12-04): handed back as yielded, so the retry this claim charged stands and the claim
     * that picks it back up is free, claimable again at the check's time but never before the retry
     * policy's first backoff from now. Not terminal; a {@code HELD} history event records it.
     */
    private void hold(TaskRef taskRef, AttemptCounters counters, ClaimCheck check, TaskProcessor processor,
                      DefaultTaskContext ctx) {
        Instant until = holdUntil(check, ctx);
        ReleaseOutcome outcome = releaseAndNotify(taskRef, ReleaseRequest.heldUntil(HELD, until), counters,
                processor, ctx);
        if (outcome == ReleaseOutcome.LOST_OWNERSHIP) {
            ownershipLost(taskRef, counters, HELD);
            return;
        }
        history(taskRef, counters, HistoryEventType.HELD, "until " + until);
    }

    /** The check's time, raised to the floor; a null or throwing answer gets the floor. */
    private Instant holdUntil(ClaimCheck check, DefaultTaskContext ctx) {
        RetryPolicy policy = holdFloorPolicy;
        Instant floor = policy != null ? policy.nextRetryAt(1) : Instant.now().plus(FALLBACK_HOLD_FLOOR);
        try {
            Instant asked = check.nextRetryAt(ctx);
            return asked != null && asked.isAfter(floor) ? asked : floor;
        } catch (RuntimeException e) {
            log.warn("ClaimCheck.nextRetryAt failed for {}; holding it until {}", ctx.taskRef(), floor, e);
            return floor;
        }
    }

    /** CANCEL (2026-12-04): FAILED with reason {@code CANCELLED}; onTerminal runs, no incident. */
    private void cancel(TaskRef taskRef, AttemptCounters counters, TaskProcessor processor, DefaultTaskContext ctx) {
        ReleaseOutcome outcome = releaseAndNotify(taskRef,
                ReleaseRequest.failedTerminal(CANCELLED, "Cancelled by the claim check"), counters, processor, ctx);
        if (outcome == ReleaseOutcome.LOST_OWNERSHIP) {
            ownershipLost(taskRef, counters, CANCELLED);
            return;
        }
        history(taskRef, counters, HistoryEventType.FAILED, CANCELLED);
        metricsReporter.taskFailed(taskRef.taskType(), CANCELLED);
    }

    private void completed(TaskRef taskRef, AttemptCounters counters, TaskProcessor processor,
                           DefaultTaskContext ctx, Instant startedAt) {
        releaseAndNotify(taskRef, ReleaseRequest.completed(), counters, processor, ctx);
        history(taskRef, counters, HistoryEventType.COMPLETED, null);
        metricsReporter.taskCompleted(taskRef.taskType(), Duration.between(startedAt, Instant.now()));
    }

    /** Lost the lease mid-execution: the work is another node's now — no release, history only. */
    private void ownershipLost(TaskRef taskRef, AttemptCounters counters, String detail) {
        history(taskRef, counters, HistoryEventType.OWNERSHIP_LOST, detail);
    }

    /**
     * An Error (OOM, AssertionError, ...) is environmental, not classifiable task data: never through
     * the FailureClassifier, never a retry against a bug that re-throws identically. Released as
     * terminal with an incident rather than stranding the claim (TaskMeshEngineFailureModesTest).
     */
    private void jvmError(TaskRef taskRef, AttemptCounters counters, Error error, TaskProcessor processor,
                          DefaultTaskContext ctx) {
        if (!ctx.isOwnershipValid()) {
            ownershipLost(taskRef, counters, summarize(error));
            return;
        }
        incidentStore.open(new Incident(taskRef, "PROCESSOR_ERROR", summarize(error), Instant.now()));
        releaseAndNotify(taskRef, ReleaseRequest.failedTerminal("PROCESSOR_ERROR", summarize(error)),
                counters, processor, ctx);
        history(taskRef, counters, HistoryEventType.FAILED, "PROCESSOR_ERROR");
        metricsReporter.taskFailed(taskRef.taskType(), "PROCESSOR_ERROR");
    }

    private void history(TaskRef taskRef, AttemptCounters counters, HistoryEventType type, String detail) {
        recordHistory(new HistoryEvent(taskRef, counters.attemptCount(), counters.retryCount(), type, detail,
                Instant.now(), nodeInfoProvider.nodeId()));
    }

    /**
     * The one place a release happens, so the one place terminality is noticed. Both the ledger's
     * write and the consumer's {@link TaskProcessor#onTerminal} run inside a single transaction
     * boundary opened here: the ledger's own transaction joins this one rather than committing
     * separately, so a consumer projection and the queue's terminal state cannot diverge, and a
     * throwing callback takes the terminal transition down with it. Keeping the boundary here
     * rather than pushing a callback down into every {@code ClaimStrategy} leaves that interface —
     * a public extension seam — untouched, and the ledgers with nothing to know about consumers.
     *
     * <p>Deliberately <b>not</b> wrapped in a try/catch, unlike {@link #recordHistory}: history is
     * audit-only and must never affect control flow, whereas vetoing a terminal transition is
     * exactly what {@link TaskProcessor#onTerminal} is documented to be able to do.
     *
     * <p>The payload is whatever the execution already loaded, never a fresh fetch — a terminal
     * reached with no execution behind it has none, and {@code TypedTaskProcessor} passes null
     * through rather than rejecting it.
     */
    /**
     * The durable half of {@code enqueue}/{@code execute}: the cold/hot pair, written in **one**
     * transaction. The two steps are always called together — the ledger writes what it owns and
     * the {@link BacklogPromoter} decides when the hot row appears — so giving them one boundary
     * halves the commit count on the enqueue path, and matters most at the tier where the ledger
     * writes only the cold row and the promoter always writes the hot one immediately.
     *
     * <p>A lost enqueue race arrives as {@link DuplicateEnqueueException} rather than being
     * swallowed inside the ledger, because a swallow only works while the failed insert is
     * isolated: inside this boundary the violation has already marked the transaction
     * rollback-only. Losing it still isn't an error — {@code enqueue} is idempotent and the
     * winner's rows are exactly what this call wanted — so it is reported as success.
     */
    private void persist(TaskRef taskRef) {
        try {
            transactionRunner.call(() -> {
                taskLedger.enqueue(taskRef);
                backlogPromoter.onEnqueue(taskRef, nodeInfoProvider.nodeId());
                return null;
            });
        } catch (DuplicateEnqueueException e) {
            log.debug("Concurrent enqueue of {} lost the race; the other caller's rows stand", taskRef);
        }
    }

    /**
     * The claim-time twin of {@link #releaseAndNotify}. D33 lets a claim terminate a task rather
     * than admit it — the case {@code release()} structurally cannot see, since the node whose
     * execution died never reaches a release — so that transition needs the same boundary and the
     * same notification as any other terminal one.
     */
    private ClaimOutcome claimAndNotify(TaskRef taskRef) {
        TaskProcessor processor = processorRegistry.isRegistered(taskRef.taskType())
                ? processorRegistry.lookup(taskRef.taskType()) : null;
        return transactionRunner.call(() -> {
            ClaimOutcome outcome = claimStrategy.claim(taskRef);
            if (outcome == ClaimOutcome.EXHAUSTED && processor != null) {
                // Read before the terminal write's row deletion is visible to us, and with no
                // payload: no execution ran, so none was ever loaded. TypedTaskProcessor passes
                // that null through rather than rejecting it.
                processor.onTerminal(new DefaultTerminalContext(taskRef, taskLedger.counters(taskRef), null,
                        TerminalOutcome.FAILED_EXHAUSTED, RETRY_BUDGET_EXHAUSTED,
                        "Retry budget exhausted with no reported outcome — the previous execution's "
                                + "node lost its lease or died without releasing",
                        nodeInfoProvider.nodeId(), Instant.now()));
            }
            return outcome;
        });
    }

    private ReleaseOutcome releaseAndNotify(TaskRef taskRef, ReleaseRequest request, AttemptCounters counters,
                                             TaskProcessor processor, DefaultTaskContext ctx) {
        return transactionRunner.call(() -> {
            ReleaseOutcome outcome = claimStrategy.release(taskRef, request);
            TerminalOutcome terminal = terminalOutcomeOf(request.disposition(), outcome);
            if (terminal != null && processor != null) {
                processor.onTerminal(new DefaultTerminalContext(taskRef, counters,
                        ctx == null ? null : ctx.payloadIfLoaded(), terminal,
                        request.reasonCode(), request.errorSummary(),
                        nodeInfoProvider.nodeId(), Instant.now()));
            }
            return outcome;
        });
    }

    /**
     * Which terminal outcome this release produced, or {@code null} if it produced none. A
     * within-budget {@code RETRY} and a {@code YIELD} are not terminal; neither is anything that
     * lost ownership, since that node wrote nothing at all.
     */
    private static TerminalOutcome terminalOutcomeOf(TerminalDisposition disposition, ReleaseOutcome outcome) {
        if (outcome == ReleaseOutcome.LOST_OWNERSHIP) {
            return null;
        }
        if (outcome == ReleaseOutcome.EXHAUSTED) {
            return TerminalOutcome.FAILED_EXHAUSTED;   // a RETRY the ledger escalated (D19)
        }
        return switch (disposition) {
            case COMPLETED -> TerminalOutcome.COMPLETED;
            case FAILED_TERMINAL -> TerminalOutcome.FAILED_NONRETRYABLE;
            case RETRY, YIELD -> null;
        };
    }

    /**
     * Every {@code historyWriter.record(...)} call in this class goes through here rather than
     * calling {@code historyWriter} directly. {@link HistoryWriter} is documented as audit-only
     * ("must never affect control flow") but nothing previously enforced that on the write side —
     * a failing write (e.g. the STARTED write, which used to run before process() even started)
     * could leak a claim or abort a release that had already succeeded. Logged loudly (silence is
     * a bug) but never rethrown.
     */
    private void recordHistory(HistoryEvent event) {
        try {
            historyWriter.record(event);
        } catch (Exception e) {
            log.error("HistoryWriter failed to record {} for {}", event.type(), event.taskRef(), e);
        }
    }

    /** Phase 5b/5c — retryable or terminal failure. */
    /**
     * A yield (2026-12-02) needs both sides: the processor stopped at a safe point and asks to
     * hand the work back ({@link TaskInterruptedException#isYield()}), and the engine confirms a
     * reason to — it is stopping, or the cluster is paused. Anything else takes the ordinary
     * failure path, so a misplaced yield costs a retry instead of looping for free.
     */
    private boolean isConfirmedYield(TaskRef taskRef, Throwable failure) {
        TaskInterruptedException interrupted = null;
        for (Throwable t = failure; t != null && interrupted == null; t = t.getCause()) {
            if (t instanceof TaskInterruptedException tie) {
                interrupted = tie;
            }
        }
        if (interrupted == null || !interrupted.isYield()) {
            return false;
        }
        if (shutdownRequested || pauseController.isPauseRequested()) {
            return true;
        }
        log.warn("Task {} asked to yield ({}) but the engine is neither stopping nor paused; "
                + "treated as a retry", taskRef, interrupted.getMessage());
        return false;
    }

    /** Hands unfinished work back as YIELDED: no retry charged, no backoff, not terminal. */
    private void yieldWork(TaskRef taskRef, AttemptCounters counters, Exception failure,
                           TaskProcessor processor, DefaultTaskContext ctx) {
        ReleaseOutcome outcome = releaseAndNotify(taskRef, ReleaseRequest.yielded(YIELDED, summarize(failure)),
                counters, processor, ctx);
        HistoryEventType type = outcome == ReleaseOutcome.LOST_OWNERSHIP ? HistoryEventType.OWNERSHIP_LOST
                : HistoryEventType.YIELDED;
        history(taskRef, counters, type, summarize(failure));
        if (outcome != ReleaseOutcome.LOST_OWNERSHIP) {
            metricsReporter.taskYielded(taskRef.taskType(), summarize(failure));
        }
    }

    private void handleFailure(TaskRef taskRef, AttemptCounters counters, Exception failure,
                                TaskProcessor processor, DefaultTaskContext ctx) {
        Classification classification = failureClassifier.classify(failure);
        ReleaseRequest request = classification.retryable()
                ? ReleaseRequest.retry(classification.reasonCode(), summarize(failure))
                : ReleaseRequest.failedTerminal(classification.reasonCode(), summarize(failure));

        ReleaseOutcome outcome = releaseAndNotify(taskRef, request, counters, processor, ctx);

        switch (outcome) {
            case LOST_OWNERSHIP -> ownershipLost(taskRef, counters, summarize(failure));
            case OK -> {
                if (classification.retryable()) {
                    history(taskRef, counters, HistoryEventType.RETRIED, classification.reasonCode());
                    metricsReporter.taskRetried(taskRef.taskType(), classification.reasonCode());
                } else {
                    openTerminalIncident(taskRef, counters, classification, failure);
                }
            }
            case EXHAUSTED -> openTerminalIncident(taskRef, counters, classification, failure);
        }
    }

    private void openTerminalIncident(TaskRef taskRef, AttemptCounters counters, Classification classification, Exception failure) {
        String reasonCode = classification.reasonCode();
        incidentStore.open(new Incident(taskRef, reasonCode, summarize(failure), Instant.now()));
        history(taskRef, counters, HistoryEventType.FAILED, reasonCode);
        metricsReporter.taskFailed(taskRef.taskType(), reasonCode);
    }

    private static String summarize(Throwable failure) {
        String message = failure.getMessage();
        return message != null ? message : failure.getClass().getSimpleName();
    }
}

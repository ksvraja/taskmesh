package com.palmyralabs.taskmesh.engine;

import com.palmyralabs.taskmesh.api.AuditEventSink;
import com.palmyralabs.taskmesh.api.BacklogPromoter;
import com.palmyralabs.taskmesh.api.ClaimStrategy;
import com.palmyralabs.taskmesh.api.FailureClassifier;
import com.palmyralabs.taskmesh.api.HeartbeatStrategy;
import com.palmyralabs.taskmesh.api.HistoryWriter;
import com.palmyralabs.taskmesh.api.IncidentStore;
import com.palmyralabs.taskmesh.api.MetricsReporter;
import com.palmyralabs.taskmesh.api.NodeInfoProvider;
import com.palmyralabs.taskmesh.api.PauseController;
import com.palmyralabs.taskmesh.api.PayloadProviderFactory;
import com.palmyralabs.taskmesh.api.ProcessorRegistry;
import com.palmyralabs.taskmesh.api.TaskLedger;
import com.palmyralabs.taskmesh.api.TaskProcessor;
import com.palmyralabs.taskmesh.api.TransactionRunner;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.api.TimeoutPolicy;
import com.palmyralabs.taskmesh.engine.impl.DefaultFailureClassifier;
import com.palmyralabs.taskmesh.engine.impl.DefaultNodeInfoProvider;
import com.palmyralabs.taskmesh.engine.impl.DefaultProcessorRegistry;
import com.palmyralabs.taskmesh.engine.impl.FixedTimeoutPolicy;
import com.palmyralabs.taskmesh.engine.impl.SchedulingConfig;
import com.palmyralabs.taskmesh.engine.impl.TaskMeshEngineImpl;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * The driving implementation (D8/module-layout.md): feeder, claim loop,
 * dispatcher, worker pool. Wires the -api interfaces together; has no idea
 * what any TaskProcessor actually does, and never branches on deployment
 * topology (single-node vs multi-node is entirely a ClaimStrategy/
 * HeartbeatStrategy/TaskLedger implementation concern).
 *
 * <p>This is the public contract — construct via {@link #builder()}.
 * {@link com.palmyralabs.taskmesh.engine.impl.TaskMeshEngineImpl} and every
 * other concrete class live in the {@code impl} sub-package; nothing there
 * should be referenced directly.
 */
public interface TaskMeshEngine {

    void start();

    void stop();

    /**
     * Local lifecycle state — not cluster-pause-aware (see {@link #pause}),
     * so every state here is instant/synchronous, unlike a cluster-wide
     * pause flag which is only as fresh as this node's next DB poll.
     */
    enum Status {
        /** Never started, or fully stopped — behaviorally identical: no poller, no claim loop, no worker pool consuming. */
        STOPPED,
        RUNNING,
        /** {@link #stop} was called: no new tasks accepted, in-flight/queued work still draining. */
        DRAINING
    }

    /** Current local lifecycle state. See {@link Status}. */
    Status getStatus();

    /**
     * Runtime worker-pool resize for backpressure-driven throttling (D30).
     * Bounded to {@code [1, the pool size the engine was built with]} — this
     * only lets a caller throttle down and recover, never scale past the
     * originally configured ceiling. The engine has no opinion on when to call
     * this; the caller owns whatever signal (latency, queue depth, ...) drives
     * the decision.
     */
    void adjustPoolSize(int size);

    /** Current core pool size — reflects the effect of {@link #adjustPoolSize}. */
    int currentPoolSize();

    /**
     * Tasks this node has accepted and queued in memory, waiting for a worker
     * thread. In-process only, no database access: tasks waiting out a retry
     * backoff stay in the store until the poller fetches them, so they are not
     * counted here. Together with {@link #activeTaskCount()} this is the local
     * load signal a backpressure caller can read cheaply on every check.
     */
    int queuedTaskCount();

    /**
     * Worker threads currently executing a task (an approximation, as
     * {@link java.util.concurrent.ThreadPoolExecutor#getActiveCount()} is).
     * In-process only, no database access.
     */
    int activeTaskCount();

    /** Operator-triggered pause — the one case AuditEventSink is written to (never for routine transitions). */
    void pause(String performedBy);

    void resume(String performedBy);

    /**
     * Operator rerun of a specific task — resets it to {@code QUEUED} (even
     * from a terminal outcome, recreating the hot claim row and clearing retry
     * counters), resolves any open incident for it, writes an
     * {@code AuditEvent}, and pushes it for immediate pickup on this node.
     */
    void rerun(TaskRef taskRef, String performedBy);

    /** Operator resolution of a task's open incident(s) without rerunning it — audited, no state reset. */
    void resolveIncident(TaskRef taskRef, String performedBy);

    /**
     * Plain enqueue — external API. Persists unconditionally; additionally
     * pushes into the execution queue if it isn't already past half
     * capacity (D25). If the gate fails, the row is still durable — the
     * engine's own poller picks it up on its next cycle.
     */
    void enqueue(TaskRef taskRef);

    /**
     * Bulk {@link #enqueue}: persists every task in <b>one transaction</b>
     * (one commit for the whole list, instead of one per task), and does not
     * push them into the execution queue — the poller / backlog promoter picks
     * them up, as it does for any enqueue that finds the queue busy. For bulk
     * intake (an upload batch submitting hundreds of tasks at a time). Joins
     * the caller's transaction if there is one.
     *
     * <p>Default: {@link #enqueue} per task, for engines without a
     * transaction-aware implementation.
     */
    default void enqueueAll(java.util.Collection<TaskRef> taskRefs) {
        taskRefs.forEach(this::enqueue);
    }

    /**
     * Priority entry point — external API. Persists (same durability
     * guarantee as {@link #enqueue}) and pushes directly into the execution
     * queue's priority lane for immediate pickup (D25).
     */
    void execute(TaskRef taskRef);

    /**
     * Like {@link #execute}, but the task is made <b>claimable at once</b>: its
     * hot {@code tm_in_flight} row is created in the same transaction as the
     * cold row ({@link BacklogPromoter#onPriorityEnqueue}), ahead of any
     * throttled backlog promotion. With a throttling promoter, {@link #execute}
     * pushes into the priority lane before the hot row exists, the claim
     * fails, and the task waits for the poller behind the whole backlog
     * (oldest first). Use for operator actions that must start promptly while
     * bulk work is running. Priority still cannot pre-empt running work: the
     * task takes the next free worker.
     *
     * <p>Default: same as {@link #execute}, for engines without a promoter.
     */
    default void executePriority(TaskRef taskRef) {
        execute(taskRef);
    }

    static Builder builder() {
        return new Builder();
    }

    class Builder {
        private NodeInfoProvider nodeInfoProvider = new DefaultNodeInfoProvider();
        private List<TaskProcessor> processors;
        private ProcessorRegistry processorRegistry;
        private List<String> taskTypes;
        private ClaimStrategy claimStrategy;
        private HeartbeatStrategy heartbeatStrategy;
        private TaskLedger taskLedger;
        private BacklogPromoter backlogPromoter;
        private FailureClassifier failureClassifier = new DefaultFailureClassifier();
        private PauseController pauseController;
        private HistoryWriter historyWriter;
        private AuditEventSink auditEventSink;
        private IncidentStore incidentStore;
        private MetricsReporter metricsReporter;
        private TimeoutPolicy timeoutPolicy = new FixedTimeoutPolicy(Duration.ofMinutes(5));
        private PayloadProviderFactory payloadProviderFactory;
        private SchedulingConfig schedulingConfig = SchedulingConfig.builder().build();
        private TransactionRunner transactionRunner = TransactionRunner.DIRECT;

        /** Optional — defaults to {@link DefaultNodeInfoProvider} (hostname+PID), so most applications never need to call this. */
        public Builder nodeInfoProvider(NodeInfoProvider nodeInfoProvider) {
            this.nodeInfoProvider = nodeInfoProvider;
            return this;
        }

        public Builder processors(List<TaskProcessor> processors) {
            this.processors = processors;
            return this;
        }

        public Builder processorRegistry(ProcessorRegistry processorRegistry) {
            this.processorRegistry = processorRegistry;
            return this;
        }

        /** Only needed if processorRegistry() is used directly instead of processors() — otherwise derived automatically. */
        public Builder taskTypes(List<String> taskTypes) {
            this.taskTypes = taskTypes;
            return this;
        }

        public Builder claimStrategy(ClaimStrategy claimStrategy) {
            this.claimStrategy = claimStrategy;
            return this;
        }

        public Builder heartbeatStrategy(HeartbeatStrategy heartbeatStrategy) {
            this.heartbeatStrategy = heartbeatStrategy;
            return this;
        }

        public Builder taskLedger(TaskLedger taskLedger) {
            this.taskLedger = taskLedger;
            return this;
        }

        public Builder backlogPromoter(BacklogPromoter backlogPromoter) {
            this.backlogPromoter = backlogPromoter;
            return this;
        }

        public Builder failureClassifier(FailureClassifier failureClassifier) {
            this.failureClassifier = failureClassifier;
            return this;
        }

        public Builder pauseController(PauseController pauseController) {
            this.pauseController = pauseController;
            return this;
        }

        public Builder historyWriter(HistoryWriter historyWriter) {
            this.historyWriter = historyWriter;
            return this;
        }

        public Builder auditEventSink(AuditEventSink auditEventSink) {
            this.auditEventSink = auditEventSink;
            return this;
        }

        public Builder incidentStore(IncidentStore incidentStore) {
            this.incidentStore = incidentStore;
            return this;
        }

        public Builder metricsReporter(MetricsReporter metricsReporter) {
            this.metricsReporter = metricsReporter;
            return this;
        }

        public Builder timeoutPolicy(TimeoutPolicy timeoutPolicy) {
            this.timeoutPolicy = timeoutPolicy;
            return this;
        }

        public Builder payloadProviderFactory(PayloadProviderFactory payloadProviderFactory) {
            this.payloadProviderFactory = payloadProviderFactory;
            return this;
        }

        public Builder schedulingConfig(SchedulingConfig schedulingConfig) {
            this.schedulingConfig = schedulingConfig;
            return this;
        }

        /**
         * Optional. Supply the tier's transaction manager so
         * {@link TaskProcessor#onTerminal} runs inside the same transaction as the
         * ledger's terminal write. Without it the callback still fires, but after
         * the ledger has committed — see {@link TransactionRunner}.
         */
        public Builder transactionRunner(TransactionRunner transactionRunner) {
            this.transactionRunner = transactionRunner;
            return this;
        }

        /**
         * Optional. Replaces the built-in FIFO queue and poller with a tier's own (2026-12-03) — see
         * {@link ExecutionLane}. Null (the default) keeps the built-in ones.
         */
        public Builder executionLane(ExecutionLane executionLane) {
            this.executionLane = executionLane;
            return this;
        }

        private ExecutionLane executionLane;

        /**
         * Optional. The application's say over each claimed task before it runs (2026-12-04); see
         * {@link com.palmyralabs.taskmesh.api.ClaimCheck}. {@code holdFloorPolicy} is the retry policy
         * whose first backoff is the shortest hold (may be null). Default: everything runs.
         */
        public Builder claimCheck(com.palmyralabs.taskmesh.api.ClaimCheck claimCheck,
                                  com.palmyralabs.taskmesh.api.RetryPolicy holdFloorPolicy) {
            this.claimCheck = claimCheck;
            this.holdFloorPolicy = holdFloorPolicy;
            return this;
        }

        private com.palmyralabs.taskmesh.api.ClaimCheck claimCheck;
        private com.palmyralabs.taskmesh.api.PressureSink pressureSink;

        /** Optional. Receives every task's pressure readings (2026-12-04). Default: discarded. */
        public Builder pressureSink(com.palmyralabs.taskmesh.api.PressureSink pressureSink) {
            this.pressureSink = pressureSink;
            return this;
        }
        private com.palmyralabs.taskmesh.api.RetryPolicy holdFloorPolicy;

        public TaskMeshEngine build() {
            Objects.requireNonNull(claimStrategy, "claimStrategy is required");
            Objects.requireNonNull(heartbeatStrategy, "heartbeatStrategy is required");
            Objects.requireNonNull(taskLedger, "taskLedger is required");
            Objects.requireNonNull(backlogPromoter, "backlogPromoter is required");
            Objects.requireNonNull(pauseController, "pauseController is required");
            Objects.requireNonNull(historyWriter, "historyWriter is required");
            Objects.requireNonNull(auditEventSink, "auditEventSink is required");
            Objects.requireNonNull(incidentStore, "incidentStore is required");
            Objects.requireNonNull(metricsReporter, "metricsReporter is required");
            Objects.requireNonNull(payloadProviderFactory, "payloadProviderFactory is required");
            if (processorRegistry == null) {
                Objects.requireNonNull(processors, "either processorRegistry or processors is required");
                processorRegistry = new DefaultProcessorRegistry(processors);
            }
            if (taskTypes == null) {
                Objects.requireNonNull(processors,
                        "taskTypes is required when processorRegistry() is supplied directly instead of processors()");
                taskTypes = processors.stream().map(TaskProcessor::taskType).toList();
            }
            TaskMeshEngineImpl engine = new TaskMeshEngineImpl(nodeInfoProvider, processorRegistry, taskTypes,
                    claimStrategy, heartbeatStrategy, taskLedger, backlogPromoter, failureClassifier, pauseController,
                    historyWriter, auditEventSink, incidentStore, metricsReporter, timeoutPolicy, payloadProviderFactory,
                    schedulingConfig, transactionRunner, executionLane);
            engine.setClaimCheck(claimCheck, holdFloorPolicy);
            engine.setPressureSink(pressureSink);
            return engine;
        }
    }
}

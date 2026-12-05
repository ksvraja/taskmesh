package com.palmyralabs.taskmesh.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.Test;

import com.palmyralabs.taskmesh.api.ClaimCheck;
import com.palmyralabs.taskmesh.api.ClaimVerdict;
import com.palmyralabs.taskmesh.api.HistoryEvent;
import com.palmyralabs.taskmesh.api.HistoryEventType;
import com.palmyralabs.taskmesh.api.NodeInfoProvider;
import com.palmyralabs.taskmesh.api.TaskContext;
import com.palmyralabs.taskmesh.api.TaskProcessor;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.api.TerminalContext;
import com.palmyralabs.taskmesh.api.TerminalOutcome;
import com.palmyralabs.taskmesh.engine.impl.SchedulingConfig;
import com.palmyralabs.taskmesh.testkit.FixedDelayRetryPolicy;
import com.palmyralabs.taskmesh.testkit.InMemoryAuditEventSink;
import com.palmyralabs.taskmesh.testkit.InMemoryBacklogPromoter;
import com.palmyralabs.taskmesh.testkit.InMemoryClaimStrategy;
import com.palmyralabs.taskmesh.testkit.InMemoryHeartbeatStrategy;
import com.palmyralabs.taskmesh.testkit.InMemoryHistoryWriter;
import com.palmyralabs.taskmesh.testkit.InMemoryIncidentStore;
import com.palmyralabs.taskmesh.testkit.InMemoryMetricsReporter;
import com.palmyralabs.taskmesh.testkit.InMemoryPauseController;
import com.palmyralabs.taskmesh.testkit.InMemoryTaskLedger;
import com.palmyralabs.taskmesh.testkit.InMemoryTaskStore;

/**
 * The claim check (2026-12-04): asked after the claim, before the task runs. CONTINUE runs it,
 * HOLD hands it back until its time (never below the retry policy's first backoff) at no extra
 * charge, CANCEL ends it FAILED with {@code CANCELLED}; a throwing check runs the task.
 */
class TaskMeshEngineClaimCheckTest {

    private static final String TYPE = "CHECKED";

    private record Harness(TaskMeshEngine engine, InMemoryHistoryWriter history, InMemoryIncidentStore incidents,
                           List<Integer> retryCounts, List<TerminalContext> terminals, AtomicInteger loads) {
    }

    /** {@code floor} is the retry policy's fixed delay: the shortest hold. */
    private Harness build(ClaimCheck check, Duration floor) {
        NodeInfoProvider node = () -> "node-1";
        InMemoryTaskStore store = new InMemoryTaskStore();
        FixedDelayRetryPolicy retryPolicy = new FixedDelayRetryPolicy(3, floor);
        InMemoryClaimStrategy claims = new InMemoryClaimStrategy(store, node, retryPolicy);
        InMemoryHistoryWriter history = new InMemoryHistoryWriter();
        InMemoryIncidentStore incidents = new InMemoryIncidentStore();
        List<Integer> retryCounts = new CopyOnWriteArrayList<>();
        List<TerminalContext> terminals = new CopyOnWriteArrayList<>();
        AtomicInteger loads = new AtomicInteger();
        TaskProcessor processor = new TaskProcessor() {
            @Override
            public String taskType() {
                return TYPE;
            }

            @Override
            public void process(TaskContext ctx) {
                retryCounts.add(ctx.retryCount());
                ctx.payload();
            }

            @Override
            public void onTerminal(TerminalContext ctx) {
                terminals.add(ctx);
            }
        };
        TaskMeshEngine engine = TaskMeshEngine.builder()
                .nodeInfoProvider(node)
                .processors(List.of(processor))
                .claimStrategy(claims)
                .heartbeatStrategy(new InMemoryHeartbeatStrategy(claims))
                .taskLedger(new InMemoryTaskLedger(store))
                .backlogPromoter(new InMemoryBacklogPromoter())
                .pauseController(new InMemoryPauseController())
                .historyWriter(history)
                .auditEventSink(new InMemoryAuditEventSink())
                .incidentStore(incidents)
                .metricsReporter(new InMemoryMetricsReporter())
                .payloadProviderFactory(type -> ref -> {
                    loads.incrementAndGet();
                    return "payload of " + ref.taskId();
                })
                .schedulingConfig(SchedulingConfig.builder().queryIntervalSeconds(1).shutdownWaitSeconds(5).build())
                .claimCheck(check, retryPolicy)
                .build();
        return new Harness(engine, history, incidents, retryCounts, terminals, loads);
    }

    /** A check that answers {@code first} once, then CONTINUE; asks the payload; holds until {@code until}. */
    private static ClaimCheck onceThenContinue(ClaimVerdict first, Instant until) {
        AtomicInteger calls = new AtomicInteger();
        return new ClaimCheck() {
            @Override
            public ClaimVerdict check(TaskContext ctx) {
                ctx.payload();
                return calls.incrementAndGet() == 1 ? first : ClaimVerdict.CONTINUE;
            }

            @Override
            public Instant nextRetryAt(TaskContext ctx) {
                return until;
            }
        };
    }

    private static List<HistoryEventType> types(Harness h) {
        return h.history().events().stream().map(HistoryEvent::type).toList();
    }

    @Test
    void continueRunsTheTaskAndSharesTheLoadedPayload() throws Exception {
        Harness h = build(onceThenContinue(ClaimVerdict.CONTINUE, null), Duration.ofMillis(10));
        h.engine().start();
        try {
            h.engine().enqueue(new TaskRef(TYPE, "c1"));
            waitUntil(() -> types(h).contains(HistoryEventType.COMPLETED));
            assertEquals(List.of(HistoryEventType.STARTED, HistoryEventType.COMPLETED), types(h));
            assertEquals(1, h.loads().get(), "the payload the check loaded is the one process uses");
        } finally {
            h.engine().stop();
        }
    }

    @Test
    void holdHandsTheTaskBackUntilItsTimeWithNoExtraCharge() throws Exception {
        Instant until = Instant.now().plusMillis(600);
        Harness h = build(onceThenContinue(ClaimVerdict.HOLD, until), Duration.ofMillis(10));
        h.engine().start();
        try {
            h.engine().enqueue(new TaskRef(TYPE, "h1"));
            waitUntil(() -> types(h).contains(HistoryEventType.COMPLETED));
            assertTrue(!Instant.now().isBefore(until.minusMillis(50)), "not run before its time");
            assertEquals(List.of(HistoryEventType.HELD, HistoryEventType.STARTED, HistoryEventType.COMPLETED),
                    types(h));
            assertEquals(List.of(0), h.retryCounts(), "the held claim's charge carries over; no retry is spent");
            assertTrue(h.history().events().get(0).detail().contains(until.toString()));
            assertTrue(h.terminals().stream().allMatch(t -> t.outcome() == TerminalOutcome.COMPLETED),
                    "a hold is not terminal");
        } finally {
            h.engine().stop();
        }
    }

    @Test
    void holdIsNeverShorterThanTheFirstBackoff() throws Exception {
        Instant started = Instant.now();
        Harness h = build(onceThenContinue(ClaimVerdict.HOLD, started.minusSeconds(3600)), Duration.ofMillis(700));
        h.engine().start();
        try {
            h.engine().enqueue(new TaskRef(TYPE, "h2"));
            waitUntil(() -> types(h).contains(HistoryEventType.COMPLETED));
            assertTrue(Duration.between(started, Instant.now()).toMillis() >= 650,
                    "a time in the past is raised to the retry policy's first backoff");
        } finally {
            h.engine().stop();
        }
    }

    @Test
    void cancelEndsTheTaskFailedWithoutRunningIt() throws Exception {
        Harness h = build(onceThenContinue(ClaimVerdict.CANCEL, null), Duration.ofMillis(10));
        h.engine().start();
        try {
            h.engine().enqueue(new TaskRef(TYPE, "x1"));
            waitUntil(() -> types(h).contains(HistoryEventType.FAILED));
            assertEquals(List.of(HistoryEventType.FAILED), types(h));
            assertEquals("CANCELLED", h.history().events().get(0).detail());
            assertTrue(h.retryCounts().isEmpty(), "process never runs");
            assertEquals(1, h.terminals().size());
            assertEquals(TerminalOutcome.FAILED_NONRETRYABLE, h.terminals().get(0).outcome());
            assertEquals("CANCELLED", h.terminals().get(0).reasonCode());
            assertTrue(h.incidents().everOpened().isEmpty(), "a cancel is the application's choice, not an incident");
        } finally {
            h.engine().stop();
        }
    }

    @Test
    void aThrowingCheckRunsTheTask() throws Exception {
        ClaimCheck broken = new ClaimCheck() {
            @Override
            public ClaimVerdict check(TaskContext ctx) {
                throw new IllegalStateException("cache unavailable");
            }

            @Override
            public Instant nextRetryAt(TaskContext ctx) {
                return null;
            }
        };
        Harness h = build(broken, Duration.ofMillis(10));
        h.engine().start();
        try {
            h.engine().enqueue(new TaskRef(TYPE, "b1"));
            waitUntil(() -> types(h).contains(HistoryEventType.COMPLETED));
            assertEquals(List.of(HistoryEventType.STARTED, HistoryEventType.COMPLETED), types(h));
        } finally {
            h.engine().stop();
        }
    }

    private static void waitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition not met within 10 s");
            }
            Thread.sleep(20);
        }
    }
}

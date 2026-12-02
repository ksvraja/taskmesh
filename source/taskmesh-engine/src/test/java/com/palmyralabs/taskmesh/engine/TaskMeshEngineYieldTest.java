package com.palmyralabs.taskmesh.engine;

import com.palmyralabs.taskmesh.api.HistoryEvent;
import com.palmyralabs.taskmesh.api.HistoryEventType;
import com.palmyralabs.taskmesh.api.NodeInfoProvider;
import com.palmyralabs.taskmesh.api.TaskContext;
import com.palmyralabs.taskmesh.api.TaskProcessor;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.engine.impl.SchedulingConfig;
import com.palmyralabs.taskmesh.exception.TaskInterruptedException;
import com.palmyralabs.taskmesh.testkit.FixedDelayRetryPolicy;
import com.palmyralabs.taskmesh.testkit.InMemoryAuditEventSink;
import com.palmyralabs.taskmesh.testkit.InMemoryBacklogPromoter;
import com.palmyralabs.taskmesh.testkit.InMemoryClaimStrategy;
import com.palmyralabs.taskmesh.testkit.InMemoryHeartbeatStrategy;
import com.palmyralabs.taskmesh.testkit.InMemoryHistoryWriter;
import com.palmyralabs.taskmesh.testkit.InMemoryIncidentStore;
import com.palmyralabs.taskmesh.testkit.InMemoryMetricsReporter;
import com.palmyralabs.taskmesh.testkit.InMemoryPauseController;
import com.palmyralabs.taskmesh.testkit.InMemoryPayloadStore;
import com.palmyralabs.taskmesh.testkit.InMemoryTaskLedger;
import com.palmyralabs.taskmesh.testkit.InMemoryTaskStore;
import com.palmyralabs.taskmesh.testkit.SingleProviderPayloadProviderFactory;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Yield on a graceful stop or cluster pause (2026-12-02): a {@link TaskInterruptedException}
 * with {@code yield = true}, confirmed by the engine being stopped or paused, hands the work
 * back without charging a retry; anything unconfirmed is an ordinary retry.
 */
class TaskMeshEngineYieldTest {

    record NoPayload() {
    }

    private static final String TYPE = "YIELDING";

    private record Harness(TaskMeshEngine engine, InMemoryHistoryWriter history, InMemoryMetricsReporter metrics,
                           InMemoryPauseController pause, InMemoryPayloadStore payloads) {
    }

    /** {@code body} gets the call number (1-based) and the context; throw to fail that attempt. */
    private Harness build(List<Integer> retryCounts, BiConsumer<Integer, TaskContext> body) {
        NodeInfoProvider node = () -> "node-1";
        InMemoryTaskStore store = new InMemoryTaskStore();
        InMemoryClaimStrategy claims = new InMemoryClaimStrategy(store, node, new FixedDelayRetryPolicy(3, Duration.ofMillis(10)));
        InMemoryHistoryWriter history = new InMemoryHistoryWriter();
        InMemoryMetricsReporter metrics = new InMemoryMetricsReporter();
        InMemoryPauseController pause = new InMemoryPauseController();
        InMemoryPayloadStore payloads = new InMemoryPayloadStore();
        TaskProcessor processor = new TaskProcessor() {
            @Override
            public String taskType() {
                return TYPE;
            }

            @Override
            public void process(TaskContext ctx) {
                retryCounts.add(ctx.retryCount());
                body.accept(retryCounts.size(), ctx);
            }
        };
        TaskMeshEngine engine = TaskMeshEngine.builder()
                .nodeInfoProvider(node)
                .processors(List.of(processor))
                .claimStrategy(claims)
                .heartbeatStrategy(new InMemoryHeartbeatStrategy(claims))
                .taskLedger(new InMemoryTaskLedger(store))
                .backlogPromoter(new InMemoryBacklogPromoter())
                .pauseController(pause)
                .historyWriter(history)
                .auditEventSink(new InMemoryAuditEventSink())
                .incidentStore(new InMemoryIncidentStore())
                .metricsReporter(metrics)
                .payloadProviderFactory(new SingleProviderPayloadProviderFactory(payloads))
                .schedulingConfig(SchedulingConfig.builder().queryIntervalSeconds(1).shutdownWaitSeconds(5).build())
                .build();
        return new Harness(engine, history, metrics, pause, payloads);
    }

    private static List<HistoryEventType> types(Harness h) {
        return h.history().events().stream().map(HistoryEvent::type).toList();
    }

    @Test
    void clusterPauseYieldsWithoutChargingARetry() throws Exception {
        List<Integer> retryCounts = new CopyOnWriteArrayList<>();
        Harness[] ref = new Harness[1];
        Harness h = build(retryCounts, (call, ctx) -> {
            if (call == 1) {
                ref[0].pause().requestPause();
                throw new TaskInterruptedException("Cluster paused", true);
            }
        });
        ref[0] = h;
        TaskRef task = new TaskRef(TYPE, "p1");
        h.payloads().store(task, new NoPayload());
        h.engine().start();
        try {
            h.engine().enqueue(task);
            waitUntil(() -> types(h).contains(HistoryEventType.YIELDED));
            h.pause().resume();
            waitUntil(() -> types(h).contains(HistoryEventType.COMPLETED));
            assertEquals(List.of(HistoryEventType.STARTED, HistoryEventType.YIELDED, HistoryEventType.STARTED,
                    HistoryEventType.COMPLETED), types(h));
            assertEquals(retryCounts.get(0), retryCounts.get(1), "resuming a yielded task charges no retry");
            assertEquals(1, h.metrics().yields().size());
            assertTrue(h.metrics().retries().isEmpty());
        } finally {
            h.engine().stop();
        }
    }

    @Test
    void unconfirmedYieldIsAnOrdinaryRetry() throws Exception {
        List<Integer> retryCounts = new CopyOnWriteArrayList<>();
        Harness h = build(retryCounts, (call, ctx) -> {
            if (call == 1) {
                throw new TaskInterruptedException("not really stopping", true);
            }
        });
        TaskRef task = new TaskRef(TYPE, "p2");
        h.payloads().store(task, new NoPayload());
        h.engine().start();
        try {
            h.engine().enqueue(task);
            waitUntil(() -> types(h).contains(HistoryEventType.COMPLETED));
            assertTrue(types(h).contains(HistoryEventType.RETRIED));
            assertTrue(!types(h).contains(HistoryEventType.YIELDED));
            assertEquals(retryCounts.get(0) + 1, retryCounts.get(1), "an unconfirmed yield is charged");
            assertTrue(h.metrics().yields().isEmpty());
        } finally {
            h.engine().stop();
        }
    }

    @Test
    void yieldFalseIsARetryEvenWhilePaused() throws Exception {
        List<Integer> retryCounts = new CopyOnWriteArrayList<>();
        Harness[] ref = new Harness[1];
        Harness h = build(retryCounts, (call, ctx) -> {
            if (call == 1) {
                ref[0].pause().requestPause();
                throw new TaskInterruptedException("interrupted, retry it", false);
            }
        });
        ref[0] = h;
        TaskRef task = new TaskRef(TYPE, "p3");
        h.payloads().store(task, new NoPayload());
        h.engine().start();
        try {
            h.engine().enqueue(task);
            waitUntil(() -> types(h).contains(HistoryEventType.RETRIED));
            assertTrue(!types(h).contains(HistoryEventType.YIELDED));
            assertTrue(h.metrics().yields().isEmpty());
            h.pause().resume();
        } finally {
            h.engine().stop();
        }
    }

    @Test
    void gracefulStopYieldsRunningWork() throws Exception {
        List<Integer> retryCounts = new CopyOnWriteArrayList<>();
        Harness h = build(retryCounts, (call, ctx) -> {
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!ctx.isShutdownRequested() && System.nanoTime() < until) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            throw new TaskInterruptedException("Node shutting down", true);
        });
        TaskRef task = new TaskRef(TYPE, "p4");
        h.payloads().store(task, new NoPayload());
        h.engine().start();
        h.engine().enqueue(task);
        waitUntil(() -> types(h).contains(HistoryEventType.STARTED));
        h.engine().stop();
        assertEquals(List.of(HistoryEventType.STARTED, HistoryEventType.YIELDED), types(h));
        assertEquals(1, h.metrics().yields().size());
        assertTrue(h.metrics().retries().isEmpty());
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

package com.palmyralabs.taskmesh.max.lane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import com.palmyralabs.taskmesh.api.PauseController;
import com.palmyralabs.taskmesh.api.PayloadProviderFactory;
import com.palmyralabs.taskmesh.api.TaskContext;
import com.palmyralabs.taskmesh.api.TaskProcessor;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.engine.TaskMeshEngine;
import com.palmyralabs.taskmesh.max.ExponentialBackoffRetryPolicy;
import com.palmyralabs.taskmesh.max.repository.TmAttemptHistoryRepository;
import com.palmyralabs.taskmesh.max.repository.TmAuditEventRepository;
import com.palmyralabs.taskmesh.max.repository.TmControlFlagRepository;
import com.palmyralabs.taskmesh.max.repository.TmHistoryEventRepository;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmIncidentRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;
import com.palmyralabs.taskmesh.max.starter.TaskmeshProfileBuilder;
import com.palmyralabs.taskmesh.starter.QueueMode;
import com.palmyralabs.taskmesh.starter.TaskmeshProperties;
import com.palmyralabs.taskmesh.starter.WorkloadProfile;

/**
 * The partitioned lane through the real engine (H2): every task completes, and no partition ever
 * runs more tasks at once than its allotment — the bulkhead — even with more workers than the
 * partitions' allotments add up to.
 */
@DataJpaTest(showSql = false)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class PartitionedLaneEngineTest {

    private static final String TYPE = "LANE";
    private static final int PARTITIONS = 3;
    private static final int PER_PARTITION = 30;
    private static final int WORKERS = 8;

    @Autowired private TmTaskRepository taskRepository;
    @Autowired private TmInFlightRepository inFlightRepository;
    @Autowired private TmHistoryEventRepository historyEventRepository;
    @Autowired private TmAttemptHistoryRepository attemptHistoryRepository;
    @Autowired private TmAuditEventRepository auditEventRepository;
    @Autowired private TmIncidentRepository incidentRepository;
    @Autowired private TmControlFlagRepository controlFlagRepository;
    @Autowired private PlatformTransactionManager transactionManager;

    private TaskMeshEngine engine;

    /** Counts what runs at once, per partition, and the peak of each. */
    static final class ConcurrencyProbe implements TaskProcessor {
        final Map<String, AtomicInteger> running = new ConcurrentHashMap<>();
        final Map<String, AtomicInteger> peak = new ConcurrentHashMap<>();
        final AtomicInteger peakTotal = new AtomicInteger();
        final AtomicInteger total = new AtomicInteger();
        final Set<String> done = ConcurrentHashMap.newKeySet();

        @Override
        public String taskType() {
            return TYPE;
        }

        @Override
        public void process(TaskContext context) throws Exception {
            String p = context.taskRef().partitionKey();
            int now = running.computeIfAbsent(p, k -> new AtomicInteger()).incrementAndGet();
            peak.computeIfAbsent(p, k -> new AtomicInteger()).accumulateAndGet(now, Math::max);
            peakTotal.accumulateAndGet(total.incrementAndGet(), Math::max);
            try {
                Thread.sleep(20);
            } finally {
                running.get(p).decrementAndGet();
                total.decrementAndGet();
            }
            done.add(context.taskRef().taskId());
        }
    }

    static final class Unpaused implements PauseController {
        @Override
        public boolean isPauseRequested() {
            return false;
        }

        @Override
        public void requestPause() {
        }

        @Override
        public void resume() {
        }
    }

    @AfterEach
    void tearDown() {
        if (engine != null) {
            engine.stop();
        }
        new TransactionTemplate(transactionManager).executeWithoutResult(s -> {
            inFlightRepository.deleteAllInBatch();
            taskRepository.deleteAllInBatch();
        });
    }

    @Test
    void everyTaskCompletesAndNoPartitionExceedsItsAllotment() throws Exception {
        ConcurrencyProbe probe = new ConcurrencyProbe();
        TaskmeshProperties properties = new TaskmeshProperties();
        properties.setProfile(WorkloadProfile.HIGH_VOLUME);
        properties.setNodeId("lane-node");
        properties.setQueueMode(QueueMode.PARTITIONED);
        properties.setWorkerPoolSize(WORKERS);
        properties.setInitialPoolSize(WORKERS);
        properties.setQueueCapacity(40);
        properties.setQueryIntervalSeconds(1);
        PayloadProviderFactory payloads = taskType -> taskRef -> "p";
        engine = TaskmeshProfileBuilder.profile(WorkloadProfile.HIGH_VOLUME)
                .properties(properties)
                .taskRepository(taskRepository)
                .inFlightRepository(inFlightRepository)
                .historyEventRepository(historyEventRepository)
                .attemptHistoryRepository(attemptHistoryRepository)
                .auditEventRepository(auditEventRepository)
                .incidentRepository(incidentRepository)
                .controlFlagRepository(controlFlagRepository)
                .transactionManager(transactionManager)
                .processors(List.of(probe))
                .payloadProviderFactory(payloads)
                .pauseController(new Unpaused())
                .retryPolicy(new ExponentialBackoffRetryPolicy(3, Duration.ofMillis(1), Duration.ofMillis(1)))
                .build();

        for (int p = 0; p < PARTITIONS; p++) {
            for (int i = 0; i < PER_PARTITION; i++) {
                engine.enqueue(new TaskRef(TYPE, "D" + p + "-" + i, "D" + p));
            }
        }

        int expected = PARTITIONS * PER_PARTITION;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (probe.done.size() < expected && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertEquals(expected, probe.done.size(), "every task completes");
        // No consumer steers allotments here, so each partition keeps its initial allotment.
        probe.peak.forEach((partition, peak) -> assertTrue(peak.get() <= PartitionedLane.INITIAL_ALLOTMENT,
                partition + " ran " + peak.get() + " at once, above its allotment of "
                        + PartitionedLane.INITIAL_ALLOTMENT));
        assertTrue(probe.peakTotal.get() <= PARTITIONS * PartitionedLane.INITIAL_ALLOTMENT,
                "8 workers, but the allotments add up to 6: " + probe.peakTotal.get());
        assertTrue(probe.peak.values().stream().allMatch(a -> a.get() == PartitionedLane.INITIAL_ALLOTMENT),
                "each partition reached its allotment: " + probe.peak);
    }
}

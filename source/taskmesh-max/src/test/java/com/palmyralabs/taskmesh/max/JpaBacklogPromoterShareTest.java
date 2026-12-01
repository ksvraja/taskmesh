package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/** Per-partition window shares (2026-12-01): weights stop one oldest partition taking the whole batch. */
@DataJpaTest
class JpaBacklogPromoterShareTest {

    @Autowired
    private TmTaskRepository taskRepository;
    @Autowired
    private TmInFlightRepository inFlightRepository;
    @Autowired
    private PlatformTransactionManager transactionManager;

    private PartitionedTaskLedger ledger;
    private JpaBacklogPromoter promoter;

    @BeforeEach
    void setUp() {
        TransactionTemplate tx = new TransactionTemplate(transactionManager);
        ledger = new PartitionedTaskLedger(taskRepository, inFlightRepository, tx, () -> "node-1",
                new ExponentialBackoffRetryPolicy(3, Duration.ofMillis(1), Duration.ofMillis(1)),
                Duration.ofMinutes(5), Duration.ofSeconds(30), Duration.ofSeconds(60),
                Duration.ofMinutes(10), Duration.ofSeconds(60));
        // non-adaptive window 300..600, queue 95 regular slots, 2 s promotion interval
        promoter = new JpaBacklogPromoter(taskRepository, inFlightRepository, tx, ledger, "node-1",
                300, 600, false, 2, 95);
    }

    private void enqueue(String partition, int n) {
        for (int i = 0; i < n; i++) {
            ledger.enqueue(new TaskRef("T", partition + "-" + i, partition));
        }
    }

    private Map<String, Long> inFlight() {
        return ledger.countClaimableByPartition("T", Instant.now());
    }

    private static PartitionWeights weights(Map<String, Double> w) {
        return new PartitionWeights() {
            @Override
            public double weight(String taskType, String partitionKey) {
                return w.getOrDefault(partitionKey, 1.0);
            }
        };
    }

    /** Without weights: today's behaviour, oldest first — the big early partition takes the batch. */
    @Test
    void withoutWeightsTheOldestPartitionTakesTheBatch() {
        enqueue("P1", 800);
        enqueue("P2", 100);
        promoter.promote("T", Instant.now(), 600);
        assertEquals(600L, inFlight().get("P1"));
        assertTrue(!inFlight().containsKey("P2"));
    }

    /** With weights: the dominant oldest partition is held to its share and the others get theirs. */
    @Test
    void withWeightsEveryPartitionGetsAShare() {
        enqueue("P1", 800);
        enqueue("P2", 100);
        enqueue("P3", 100);
        promoter.setPartitionWeights(weights(Map.of()));
        promoter.promote("T", Instant.now(), 600);

        Map<String, Long> f = inFlight();
        // Nothing in flight yet: each partition starts at the queue-derived floor, ceil(95 x 2) = 190,
        // so the younger partitions get all their rows despite P1 being oldest ...
        assertEquals(100L, f.get("P2"));
        assertEquals(100L, f.get("P3"));
        // ... and the work-conserving final round fills the remaining 210 slots from P1: 190 + 210.
        assertEquals(400L, f.get("P1"));
        assertEquals(600L, f.values().stream().mapToLong(Long::longValue).sum(), "no slot left empty");
    }

    /** A low-weight partition already holding more than its share is skipped while others are promoted. */
    @Test
    void aSlowPartitionOverItsShareIsSkipped() {
        // Both partitions in flight first (shares are computed among in-flight partitions).
        enqueue("P1", 400);
        enqueue("P2", 100);
        promoter.promote("T", Instant.now(), 600);          // no weights yet: P1 400, P2 100
        inFlightRepository.findAll().stream().filter(r -> r.getPartitionKey().equals("P1")).limit(300)
                .forEach(inFlightRepository::delete);        // P1 drains to 100; level 200 < low 300
        for (int i = 0; i < 600; i++) {
            ledger.enqueue(new TaskRef("T", "P2-more-" + i, "P2"));
        }
        ledger.enqueue(new TaskRef("T", "P1-late", "P1"));   // P1 still has (newer) backlog

        promoter.setPartitionWeights(weights(Map.of("P1", 0.1)));
        promoter.promote("T", Instant.now(), 600);

        Map<String, Long> f = inFlight();
        // P1's cap: max(floor = min(600/2, ceil(95/2 x 2)) = 95, 600 x 0.1/1.1 = 55) = 95; it holds 100.
        assertEquals(100L, f.get("P1"), "P1 (weight 0.1, over its share) gets nothing new");
        assertTrue(f.get("P2") > 100, "the healthy partition is promoted instead: " + f.get("P2"));
    }

    /** Only one partition has backlog: shares must not leave the window empty. */
    @Test
    void aLonePartitionStillFillsTheBatch() {
        enqueue("P1", 800);
        promoter.setPartitionWeights(weights(Map.of()));
        promoter.promote("T", Instant.now(), 600);
        assertEquals(600L, inFlight().get("P1"), "work-conserving: share caps never leave space unused");
    }
}

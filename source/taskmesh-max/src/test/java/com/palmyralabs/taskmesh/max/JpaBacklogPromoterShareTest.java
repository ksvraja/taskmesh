package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.palmyralabs.taskmesh.api.PartitionHoldFilter;
import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.max.entity.TmInFlightEntity;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/**
 * Promotion selection by partition weight (2026-12-01): cold start takes 80% oldest-first and
 * discovers the rest; with weights, four weight buckets share 98% and a NOT IN query discovers
 * new partitions with the last 2%.
 */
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
        // non-adaptive window 300..600: an empty window promotes a fill of 600
        promoter = new JpaBacklogPromoter(taskRepository, inFlightRepository, tx, ledger, "node-1",
                300, 600, false, 2, 95);
    }

    /** Enqueues n rows for a partition, then pauses so the next partition's rows are strictly younger. */
    private void enqueue(String partition, int n) throws InterruptedException {
        for (int i = 0; i < n; i++) {
            ledger.enqueue(new TaskRef("T", partition + "-" + i, partition));
        }
        Thread.sleep(15);
    }

    private Map<String, Long> inFlight() {
        return inFlightRepository.findAll().stream()
                .collect(Collectors.groupingBy(TmInFlightEntity::getPartitionKey, Collectors.counting()));
    }

    private static PartitionWeights weights(Map<String, Double> weighted) {
        return new PartitionWeights() {
            @Override
            public double weight(String taskType, String partitionKey) {
                return weighted.getOrDefault(partitionKey, 1.0);
            }

            @Override
            public Map<String, Double> weighted(String taskType) {
                return weighted;
            }
        };
    }

    private void hold(String... partitions) {
        promoter.setPartitionHoldFilter(new PartitionHoldFilter() {
            @Override
            public Set<String> excludedPartitionKeys(String taskType) {
                return Set.of(partitions);
            }
        });
    }

    /** Without weights: one query, oldest first — the oldest partition takes the fill. */
    @Test
    void withoutWeightsTheOldestPartitionTakesTheFill() throws InterruptedException {
        enqueue("P1", 800);
        enqueue("P2", 100);
        promoter.promote("T", Instant.now(), Integer.MAX_VALUE);
        assertEquals(Map.of("P1", 600L), inFlight());
    }

    /** Cold start: 80% oldest-first, then NOT IN what that returned for the rest. */
    @Test
    void coldStartTakesEightyPercentThenDiscoversOtherPartitions() throws InterruptedException {
        enqueue("P1", 800);
        enqueue("P2", 100);
        enqueue("P3", 100);
        promoter.setPartitionWeights(weights(Map.of()));
        promoter.promote("T", Instant.now(), Integer.MAX_VALUE);

        Map<String, Long> f = inFlight();
        assertEquals(480L, f.get("P1"), "the first query: 80% of 600, oldest first");
        assertEquals(100L, f.get("P2"), "the discovery query takes the next-oldest other partitions");
        assertEquals(20L, f.get("P3"));
    }

    /** Cold start with a small backlog: the first query comes back short, so there is nothing to discover. */
    @Test
    void coldStartWithASmallBacklogTakesItAll() throws InterruptedException {
        enqueue("P1", 50);
        enqueue("P2", 30);
        promoter.setPartitionWeights(weights(Map.of()));
        promoter.promote("T", Instant.now(), Integer.MAX_VALUE);
        assertEquals(Map.of("P1", 50L, "P2", 30L), inFlight());
    }

    /** Cold start with nothing queued at all: no rows, no failure. */
    @Test
    void coldStartWithNoBacklogPromotesNothing() {
        promoter.setPartitionWeights(weights(Map.of()));
        assertEquals(0, promoter.promote("T", Instant.now(), Integer.MAX_VALUE));
    }

    /** With weights: buckets share 98% by summed weight; NOT IN finds the new partition for the last 2%. */
    @Test
    void weightedBucketsShareTheFillAndDiscoveryBringsInANewPartition() throws InterruptedException {
        enqueue("P1", 800);
        enqueue("P2", 800);
        enqueue("P3", 100);   // not weighted: new
        promoter.setPartitionWeights(weights(Map.of("P1", 1.0, "P2", 0.2)));
        promoter.promote("T", Instant.now(), Integer.MAX_VALUE);

        Map<String, Long> f = inFlight();
        // 98% of 600 = 588: P1 (bucket >= 0.75) 588 x 1.0/1.2 = 490; P2 (bucket < 0.25) 588 x 0.2/1.2 = 98
        assertEquals(490L, f.get("P1"));
        assertEquals(98L, f.get("P2"), "the slow partition gets its smaller part, though older than P3");
        assertEquals(12L, f.get("P3"), "the remaining 2%, found by NOT IN the weighted partitions");
    }

    /**
     * A small fill (2026-12-01, bench E57): rounding the bucket shares up used to leave the
     * discovery query nothing, so a new partition waited promotion after promotion.
     */
    @Test
    void aSmallFillStillLeavesRoomForDiscovery() throws InterruptedException {
        enqueue("P1", 800);
        enqueue("P2", 800);
        enqueue("P3", 800);
        enqueue("NEW", 50);
        // 1.0 / 0.55 / 0.3 fall in three buckets whose rounded-up shares of 98% would fill all 25 rows
        promoter.setPartitionWeights(weights(Map.of("P1", 1.0, "P2", 0.55, "P3", 0.3)));
        promoter.promote("T", Instant.now(), 25);
        assertTrue(inFlight().getOrDefault("NEW", 0L) >= 1, "discovery always gets a row: " + inFlight());
    }

    /** Partitions of similar weight share one bucket query; oldest first within it. */
    @Test
    void partitionsOfSimilarWeightShareABucket() throws InterruptedException {
        enqueue("P1", 300);
        enqueue("P2", 800);
        promoter.setPartitionWeights(weights(Map.of("P1", 1.0, "P2", 0.9)));
        promoter.promote("T", Instant.now(), Integer.MAX_VALUE);

        Map<String, Long> f = inFlight();
        // one bucket, 588 rows, oldest first: all 300 of P1, then 288 of P2; nothing new to discover
        assertEquals(300L, f.get("P1"));
        assertEquals(288L, f.get("P2"));
    }

    /** A held partition is excluded from the buckets and from discovery alike. */
    @Test
    void aHeldPartitionIsNeverSelected() throws InterruptedException {
        enqueue("P1", 800);
        enqueue("P2", 800);
        promoter.setPartitionWeights(weights(Map.of("P1", 1.0, "P2", 1.0)));
        hold("P1");
        promoter.promote("T", Instant.now(), Integer.MAX_VALUE);

        Map<String, Long> f = inFlight();
        assertTrue(!f.containsKey("P1"), "held: " + f);
        assertEquals(588L, f.get("P2"), "P2 alone in its bucket gets the 98%; discovery finds nothing else");
    }

    /** Every weighted partition held: the weighted list is empty after the hold, so the cold path runs. */
    @Test
    void allWeightedPartitionsHeldFallsBackToTheColdPath() throws InterruptedException {
        enqueue("P1", 800);
        enqueue("P2", 800);
        promoter.setPartitionWeights(weights(Map.of("P1", 1.0)));
        hold("P1");
        promoter.promote("T", Instant.now(), Integer.MAX_VALUE);

        Map<String, Long> f = inFlight();
        assertTrue(!f.containsKey("P1"), "held: " + f);
        assertEquals(480L, f.get("P2"), "80% oldest-first excluding the held one; nothing else to discover");
    }
}

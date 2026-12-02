package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.palmyralabs.taskmesh.api.ClaimOutcome;
import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.api.ReleaseRequest;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/**
 * Drain scenarios at the poller (2026-12-02), paired with the bench drain run ({@code drain.py}).
 * Each "cycle" is one poll: pull a page, claim it, complete what finishes this cycle.
 */
@DataJpaTest
class PartitionedTaskLedgerDrainTest {

    private static final int PAGE = 8;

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
                new ExponentialBackoffRetryPolicy(10, Duration.ofMinutes(1), Duration.ofHours(1)),
                Duration.ofMinutes(5), Duration.ofSeconds(30), Duration.ofSeconds(60),
                Duration.ofMinutes(10), Duration.ofSeconds(60));
        promoter = new JpaBacklogPromoter(taskRepository, inFlightRepository, tx, ledger, "node-1", 500, 1000);
    }

    private void enqueue(String partition, int n) {
        for (int i = 0; i < n; i++) {
            ledger.enqueue(new TaskRef("D", partition + "-" + i, partition));
        }
    }

    private long hot(String partition) {
        return inFlightRepository.findAll().stream().filter(f -> partition.equals(f.getPartitionKey())).count();
    }

    private static long count(List<TaskRef> rows, String partition) {
        return rows.stream().filter(r -> partition.equals(r.partitionKey())).count();
    }

    /** D1: a small partition drains completely while a big one keeps the pages full. */
    @Test
    void d1SmallPartitionDrainsAndTheBigOneTakesItsShare() {
        enqueue("SMALL", 5);
        enqueue("BIG", 40);
        promoter.promote("D", Instant.now().minusSeconds(10), 100);
        int cycles = 0;
        List<Integer> pageSizes = new ArrayList<>();
        while (hot("BIG") > 0 && cycles < 50) {
            List<TaskRef> page = ledger.pullPending(Instant.now(), PAGE);
            pageSizes.add(page.size());
            for (TaskRef r : page) {
                if (ledger.claim(r) == ClaimOutcome.WON) {
                    ledger.release(r, ReleaseRequest.completed());
                }
            }
            cycles++;
        }
        assertEquals(0, hot("SMALL"), "the small partition drained, nothing stranded");
        assertEquals(0, hot("BIG"));
        long fullPages = pageSizes.stream().filter(n -> n == PAGE).count();
        System.out.println("[D1] cycles=" + cycles + " pages=" + pageSizes);
        assertTrue(fullPages >= pageSizes.size() - 1, "every page but the last is full: " + pageSizes);
    }

    /**
     * D2: the slow partition's tail (capped at 2, one completion every third cycle) drains while the
     * others' pages stay full — the crowded-page fix under draining.
     */
    @Test
    void d2SlowTailDrainsWithoutStarvingTheOthers() {
        enqueue("SLOW", 10);
        promoter.promote("D", Instant.now().minusSeconds(20), 10);     // older: sorts first
        enqueue("FAST", 40);
        promoter.promote("D", Instant.now().minusSeconds(10), 40);
        ledger.setPartitionWeights(new PartitionWeights() {
            @Override
            public int maxRunning(String taskType, String partitionKey) {
                return "SLOW".equals(partitionKey) ? 2 : Integer.MAX_VALUE;
            }
        });
        List<TaskRef> slowRunning = new ArrayList<>();
        List<Long> fastPerPage = new ArrayList<>();
        int cycles = 0;
        while ((hot("SLOW") > 0 || hot("FAST") > 0) && cycles < 100) {
            List<TaskRef> page = ledger.pullPending(Instant.now(), PAGE);
            if (hot("FAST") > 0) {
                fastPerPage.add(count(page, "FAST"));
            }
            for (TaskRef r : page) {
                if (slowRunning.contains(r) || ledger.claim(r) != ClaimOutcome.WON) {
                    continue;
                }
                if ("SLOW".equals(r.partitionKey())) {
                    slowRunning.add(r);
                } else {
                    ledger.release(r, ReleaseRequest.completed());
                }
            }
            if (cycles % 3 == 2 && !slowRunning.isEmpty()) {
                ledger.release(slowRunning.remove(0), ReleaseRequest.completed());
            }
            cycles++;
        }
        System.out.println("[D2] cycles=" + cycles + " fastPerPage=" + fastPerPage);
        assertEquals(0, hot("SLOW"), "the slow tail drained");
        assertEquals(0, hot("FAST"));
        assertTrue(fastPerPage.subList(0, fastPerPage.size() - 1).stream().allMatch(n -> n >= PAGE - 2),
                "the fast partition fills the page beside the 2 slow slots: " + fastPerPage);
    }
}

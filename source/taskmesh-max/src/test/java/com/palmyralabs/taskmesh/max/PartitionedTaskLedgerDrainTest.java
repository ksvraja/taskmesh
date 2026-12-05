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
}

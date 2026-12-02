package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.data.domain.PageRequest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.max.entity.TmTaskEntity;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/**
 * The promotion rule (2026-12-02): oldest first in runs of 512, partitions at their target skipped,
 * run 7 only when something was skipped. Window fixed at low 100 / high 400 (horizon 40 s).
 */
@DataJpaTest
class PromotionPassTest {

    private static final long SECOND = 1_000_000_000L;

    @Autowired
    private TmTaskRepository taskRepository;
    @Autowired
    private TmInFlightRepository inFlightRepository;
    @Autowired
    private PlatformTransactionManager transactionManager;

    private PartitionedTaskLedger ledger;
    private Runnable peerBeforeFirstWrite = () -> { };

    @BeforeEach
    void setUp() {
        ledger = new PartitionedTaskLedger(taskRepository, inFlightRepository, new TransactionTemplate(transactionManager),
                () -> "node-1", new ExponentialBackoffRetryPolicy(3, Duration.ofMillis(1), Duration.ofMillis(1)),
                Duration.ofMinutes(5), Duration.ofSeconds(30), Duration.ofSeconds(60),
                Duration.ofMinutes(10), Duration.ofSeconds(60));
    }

    /** Runs a "peer node" action before the promoter's third transaction (count, select, then the first write). */
    private final class PeerTemplate extends TransactionTemplate {
        private int n;

        PeerTemplate() {
            super(transactionManager);
        }

        @Override
        public <T> T execute(TransactionCallback<T> action) throws TransactionException {
            if (++n == 3) {
                peerBeforeFirstWrite.run();
            }
            return super.execute(action);
        }
    }

    private JpaBacklogPromoter promoter() {
        return new JpaBacklogPromoter(taskRepository, inFlightRepository, new PeerTemplate(), ledger, "node-1", 100, 400);
    }

    private void enqueue(String partition, int n) throws InterruptedException {
        for (int i = 0; i < n; i++) {
            ledger.enqueue(new TaskRef("T", partition + "-" + i, partition));
        }
        Thread.sleep(5);   // the next partition's rows are younger
    }

    private long hot(String partition) {
        return inFlightRepository.findAll().stream().filter(f -> partition.equals(f.getPartitionKey())).count();
    }

    private long clock = System.nanoTime() + 10 * SECOND;

    /**
     * P1 measured as slow: a known, tiny rate (one claim over two ticks). The ticks run ahead of the
     * promoter's own, which then fall in the "past" and are ignored — the measured rate stands.
     */
    private void measureSlow(String partition) {
        PartitionDrainRates rates = ledger.drainRates();
        Set<String> keys = Set.of(PartitionDrainRates.key("T", partition));
        rates.tick(clock += SECOND, keys);
        rates.recordClaim("T", partition);
        rates.tick(clock += SECOND, keys);
        rates.tick(clock += SECOND, keys);
    }

    @Test
    void coldStartFillsOldestFirstUpToHigh() throws InterruptedException {
        enqueue("P1", 300);
        enqueue("P2", 300);
        assertEquals(400, promoter().promote("T", Instant.now(), Integer.MAX_VALUE));
        assertEquals(300, hot("P1"), "oldest first: all of P1");
        assertEquals(100, hot("P2"), "then P2 up to high");
    }

    /** The two-node stall: a slow partition's stock no longer counts beyond its target, so others are promoted. */
    @Test
    void aSlowPartitionAtItsTargetIsSkippedAndTheOthersFill() throws InterruptedException {
        enqueue("P1", 1_000);
        enqueue("P2", 1_000);
        JpaBacklogPromoter promoter = promoter();
        assertEquals(400, promoter.promote("T", Instant.now(), Integer.MAX_VALUE));
        assertEquals(400, hot("P1"), "cold: the oldest partition takes the window");
        measureSlow("P1");
        int promoted = promoter.promote("T", Instant.now(), Integer.MAX_VALUE);
        assertEquals(400, hot("P1"), "slow P1 is at its target: skipped");
        assertTrue(hot("P2") > 0 && promoted == hot("P2"), "P2 promoted despite P1's stock: " + promoted);
    }

    /** Only an excluded partition has backlog: run 7 fills to the raw high mark, and not beyond. */
    @Test
    void run7FillsWhatTheExclusionsHeldBackUpToRawHigh() throws InterruptedException {
        enqueue("P1", 2_000);
        JpaBacklogPromoter promoter = promoter();
        assertEquals(200, promoter.promote("T", Instant.now(), 200));
        measureSlow("P1");
        assertEquals(200, promoter.promote("T", Instant.now(), Integer.MAX_VALUE), "run 7: up to high (400) by raw rows");
        assertEquals(400, hot("P1"));
        measureSlow("P1");
        assertEquals(0, promoter.promote("T", Instant.now(), Integer.MAX_VALUE), "at raw high: no pile-up");
    }

    /** A chunk lost to a peer is followed by the next run, which selects again. */
    @Test
    void aLostChunkIsSelectedAgainInTheNextRun() throws InterruptedException {
        enqueue("P1", 200);
        enqueue("P2", 1_000);
        peerBeforeFirstWrite = () -> {
            List<String> ids = taskRepository.findUnpromoted("T", PageRequest.of(0, 10_000)).stream()
                    .filter(t -> t.getPartitionKey().equals("P1")).map(TmTaskEntity::getTaskId).toList();
            taskRepository.stampPromoted("T", Set.of("P1"), ids, Instant.now().minusSeconds(1));
        };
        int promoted = promoter().promote("T", Instant.now(), Integer.MAX_VALUE);
        assertEquals(0, hot("P1"), "the peer kept P1");
        assertEquals(400, promoted, "the next runs filled the window from P2");
        assertEquals(400, hot("P2"));
    }

    @Test
    void keepUpToTrimsEachPartitionToItsRoom() {
        List<TmTaskEntity> rows = List.of(row("A"), row("A"), row("A"), row("B"), row("B"));
        List<TmTaskEntity> kept = PromotionPass.keepUpTo(rows, 10, p -> p.equals("A") ? 1 : Long.MAX_VALUE);
        assertEquals(3, kept.size(), "1 of A, both of B");
    }

    @Test
    void byWeightSharesTheRunAndPassesOnUnusedShares() {
        List<TmTaskEntity> rows = new java.util.ArrayList<>();
        for (int i = 0; i < 10; i++) {
            rows.add(row("A"));
        }
        rows.add(row("B"));
        PartitionWeights equal = new PartitionWeights() {
            @Override
            public double weight(String taskType, String partitionKey) {
                return 1.0;
            }
        };
        List<TmTaskEntity> kept = PromotionPass.byWeight(rows, 6, equal);
        assertEquals(6, kept.size(), "B could use only 1 of its 3: A takes the rest");
        assertEquals(1, kept.stream().filter(r -> r.getPartitionKey().equals("B")).count());
    }

    private static TmTaskEntity row(String partition) {
        TmTaskEntity e = new TmTaskEntity();
        e.setTaskType("T");
        e.setPartitionKey(partition);
        e.setTaskId(partition + "-" + System.nanoTime());
        return e;
    }
}

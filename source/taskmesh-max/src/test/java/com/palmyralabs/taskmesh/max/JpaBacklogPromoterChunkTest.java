package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.data.domain.PageRequest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.max.entity.TmTaskEntity;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/**
 * Fetch size vs commit size, and losing rows to a peer node (2026-12-01). One cycle selects up to
 * min(4096, high - claimable) rows and writes them in transactions of at most
 * {@link JpaBacklogPromoter#COMMIT_CHUNK} rows. A chunk that wins nothing drops the rest of the
 * selection; a chunk that wins part keeps going; either way the shortfall is selected again.
 */
@DataJpaTest
class JpaBacklogPromoterChunkTest {

    @Autowired
    private TmTaskRepository taskRepository;
    @Autowired
    private TmInFlightRepository inFlightRepository;
    @Autowired
    private PlatformTransactionManager transactionManager;

    private PartitionedTaskLedger ledger;
    private final AtomicInteger transactions = new AtomicInteger();

    /**
     * Counts the transactions the promoter opens (inside the test transaction they join it, which
     * is fine) and can run a "peer node" action just before a given one.
     */
    private final class CountingTemplate extends TransactionTemplate {
        private final int peerBefore;
        private final Runnable peer;

        CountingTemplate(PlatformTransactionManager tm, int peerBefore, Runnable peer) {
            super(tm);
            this.peerBefore = peerBefore;
            this.peer = peer;
        }

        @Override
        public <T> T execute(TransactionCallback<T> action) throws TransactionException {
            if (transactions.incrementAndGet() == peerBefore) {
                peer.run();
            }
            return super.execute(action);
        }
    }

    @BeforeEach
    void setUp() {
        ledger = new PartitionedTaskLedger(taskRepository, inFlightRepository, new TransactionTemplate(transactionManager),
                () -> "node-1", new ExponentialBackoffRetryPolicy(3, Duration.ofMillis(1), Duration.ofMillis(1)),
                Duration.ofMinutes(5), Duration.ofSeconds(30), Duration.ofSeconds(60),
                Duration.ofMinutes(10), Duration.ofSeconds(60));
    }

    private void enqueue(String partition, int n) {
        for (int i = 0; i < n; i++) {
            ledger.enqueue(new TaskRef("T", partition + "-" + i, partition));
        }
    }

    /** A peer node stamps every unpromoted row of one partition (it promoted them first). */
    private Runnable peerTakes(String partition) {
        return () -> {
            List<String> ids = taskRepository.findUnpromoted("T", PageRequest.of(0, 100_000)).stream()
                    .filter(t -> t.getPartitionKey().equals(partition)).map(TmTaskEntity::getTaskId).toList();
            taskRepository.stampPromoted("T", Set.of(partition), ids, Instant.now().minusSeconds(1));
        };
    }

    private JpaBacklogPromoter promoter(int peerBefore, Runnable peer) {
        return new JpaBacklogPromoter(taskRepository, inFlightRepository,
                new CountingTemplate(transactionManager, peerBefore, peer), ledger, "node-1", 1_500, 3_000);
    }

    @Test
    void aCycleFillsTheWindowAndCommitsInChunksOf512() {
        enqueue("P1", 2_000);
        // Empty window: room is 3000 (high); the backlog has 2000, so one cycle selects all 2000.
        int promoted = promoter(0, () -> { }).promote("T", Instant.now(), 10_000);

        assertEquals(2_000, promoted, "fetch size = min(4096, high - claimable), bounded by the backlog");
        assertEquals(2_000, inFlightRepository.count());
        // measure + select + 4 writes (512 + 512 + 512 + 464)
        assertEquals(6, transactions.get(), "2000 rows commit as 4 chunks of at most 512");
    }

    /** A short selection with no loss means the backlog is used up: no second select. */
    @Test
    void aSmallSelectionIsOneWriteAndNoReselect() {
        enqueue("P1", 100);
        assertEquals(100, promoter(0, () -> { }).promote("T", Instant.now(), 10_000));
        assertEquals(3, transactions.get(), "measure + select + 1 write");
    }

    /** The first chunk wins nothing: the rest of the selection is dropped and the cycle selects again. */
    @Test
    void aFullyLostChunkDropsTheSelectionAndSelectsAgain() throws InterruptedException {
        enqueue("P1", 600);          // oldest: the first chunk is all P1
        Thread.sleep(20);
        enqueue("P2", 1_000);
        // Transaction 3 is the first write: just before it, a peer promotes all of P1.
        int promoted = promoter(3, peerTakes("P1")).promote("T", Instant.now(), 10_000);

        assertEquals(1_000, promoted, "the re-select finds P2 and promotes all of it");
        assertEquals(1_000, inFlightRepository.count());
        // measure + select + lost write + re-select + 2 writes (512 + 488)
        assertEquals(6, transactions.get());
    }

    /** The first chunk wins part: the selection is still written, and the shortfall is re-selected. */
    @Test
    void aPartlyLostChunkKeepsGoingAndTopsUp() throws InterruptedException {
        enqueue("P1", 300);          // first chunk = 300 P1 + 212 P2
        Thread.sleep(20);
        enqueue("P2", 1_000);
        int promoted = promoter(3, peerTakes("P1")).promote("T", Instant.now(), 10_000);

        assertEquals(1_000, promoted, "every P2 row is promoted in this cycle");
        assertEquals(1_000, inFlightRepository.count());
        // measure + select + 3 writes (212 won of 512, 512, 276) + re-select for the shortfall (empty)
        assertEquals(6, transactions.get());
    }
}

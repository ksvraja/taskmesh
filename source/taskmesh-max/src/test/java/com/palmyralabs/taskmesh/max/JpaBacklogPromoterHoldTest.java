package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.palmyralabs.taskmesh.api.PartitionHoldFilter;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.max.entity.PartitionedTaskId;
import com.palmyralabs.taskmesh.max.entity.TaskId;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/** PartitionHoldFilter: held partitions are not promoted; everything else, and in-flight work, is unaffected. */
@DataJpaTest
class JpaBacklogPromoterHoldTest {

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
        promoter = new JpaBacklogPromoter(taskRepository, inFlightRepository, tx, ledger, "node-1", 500, 1000);
    }

    private void enqueue(String partition, int count) {
        for (int i = 0; i < count; i++) {
            ledger.enqueue(new TaskRef("T", partition + "-" + i, partition));
        }
    }

    private boolean hot(String partition, int i) {
        return inFlightRepository.findById(new TaskId("T", partition + "-" + i)).isPresent();
    }

    @Test
    void heldPartitionIsNotPromotedOthersAre() {
        enqueue("58", 3);
        enqueue("59", 3);
        promoter.setPartitionHoldFilter(taskType -> Set.of("58"));

        assertEquals(3, promoter.promote("T", Instant.now(), 100));

        for (int i = 0; i < 3; i++) {
            assertTrue(!hot("58", i), "held partition 58 must stay in the backlog");
            assertTrue(hot("59", i), "partition 59 must be promoted");
            assertTrue(taskRepository.findById(new PartitionedTaskId("T", "58-" + i, "58")).orElseThrow()
                    .getPromotedAt() == null, "held rows keep promoted_at null so they are picked up after resume");
        }
    }

    @Test
    void releasingTheHoldPromotesTheBacklogOnTheNextCycle() {
        enqueue("58", 2);
        promoter.setPartitionHoldFilter(taskType -> Set.of("58"));
        assertEquals(0, promoter.promote("T", Instant.now(), 100));

        promoter.setPartitionHoldFilter(PartitionHoldFilter.NONE);
        assertEquals(2, promoter.promote("T", Instant.now(), 100));
        assertTrue(hot("58", 0) && hot("58", 1));
    }

    /** hasExclusions false: the filtered query is never asked for, and nothing is held. */
    @Test
    void noExclusionsSkipsTheKeyLookupEntirely() {
        enqueue("58", 2);
        AtomicInteger keyCalls = new AtomicInteger();
        promoter.setPartitionHoldFilter(new PartitionHoldFilter() {
            @Override
            public boolean hasExclusions(String taskType) {
                return false;
            }

            @Override
            public Set<String> excludedPartitionKeys(String taskType) {
                keyCalls.incrementAndGet();
                return Set.of("58");
            }
        });

        assertEquals(2, promoter.promote("T", Instant.now(), 100));
        assertEquals(0, keyCalls.get(), "excludedPartitionKeys must not be called when hasExclusions is false");
    }

    /** An empty answer means no criterion: everything is promoted. */
    @Test
    void emptyExclusionSetPromotesEverything() {
        enqueue("58", 2);
        promoter.setPartitionHoldFilter(new PartitionHoldFilter() {
            @Override
            public boolean hasExclusions(String taskType) {
                return true;
            }

            @Override
            public Set<String> excludedPartitionKeys(String taskType) {
                return Set.of();
            }
        });
        assertEquals(2, promoter.promote("T", Instant.now(), 100));
    }

    /** A failing filter must never release a held partition: that cycle promotes nothing at all. */
    @Test
    void failingFilterPromotesNothingThatCycle() {
        enqueue("58", 2);
        enqueue("59", 2);
        promoter.setPartitionHoldFilter(taskType -> {
            throw new IllegalStateException("division table unreachable");
        });
        assertEquals(0, promoter.promote("T", Instant.now(), 100));
        assertEquals(0, inFlightRepository.count());
    }

    /** Priority execution is the operator override: it bypasses the filter. */
    @Test
    void priorityEnqueueBypassesTheFilter() {
        TaskRef ref = new TaskRef("T", "58-urgent", "58");
        ledger.enqueue(ref);
        promoter.setPartitionHoldFilter(taskType -> Set.of("58"));

        promoter.onPriorityEnqueue(ref, "node-1");

        assertTrue(inFlightRepository.findById(new TaskId("T", "58-urgent")).isPresent());
    }
}

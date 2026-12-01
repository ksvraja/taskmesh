package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.palmyralabs.taskmesh.api.ClaimOutcome;
import com.palmyralabs.taskmesh.api.PartitionHoldFilter;
import com.palmyralabs.taskmesh.api.ReleaseRequest;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.max.entity.TaskId;
import com.palmyralabs.taskmesh.max.entity.TaskStatus;
import com.palmyralabs.taskmesh.max.entity.TmInFlightEntity;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/** A held partition's retries are deferred at claim time, counters untouched; first executions still run. */
@DataJpaTest
class PartitionedTaskLedgerRetryHoldTest {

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

    /** Enqueue, promote, claim and fail once: leaves a RELEASED row waiting to retry. */
    private TaskRef retryWaiting(String partition, String id) {
        TaskRef ref = new TaskRef("T", id, partition);
        ledger.enqueue(ref);
        promoter.promote("T", Instant.now(), 100);
        assertEquals(ClaimOutcome.WON, ledger.claim(ref));
        ledger.release(ref, ReleaseRequest.retry("BOOM", "first failure"));
        assertEquals(TaskStatus.RELEASED, hot(ref).getStatus());
        return ref;
    }

    private TmInFlightEntity hot(TaskRef ref) {
        return inFlightRepository.findById(new TaskId(ref.taskType(), ref.taskId())).orElseThrow();
    }

    @Test
    void heldRetryIsDeferredByTheSameIntervalWithoutTouchingCounters() {
        TaskRef ref = retryWaiting("58", "58-1");
        TmInFlightEntity before = hot(ref);
        ledger.setPartitionHoldFilter(taskType -> Set.of("58"));

        Instant asked = Instant.now();
        assertEquals(ClaimOutcome.LOST, ledger.claim(ref), "a held retry is not claimed");

        TmInFlightEntity after = hot(ref);
        assertEquals(TaskStatus.RELEASED, after.getStatus());
        assertEquals(before.getRetryCount(), after.getRetryCount(), "no claim, no billing");
        assertEquals(before.getAttemptCount(), after.getAttemptCount());
        // Same interval as retryRelease gave it: 1 min x 2^(retry+1-1) for the next retry.
        Duration interval = Duration.ofMinutes(1L << Math.max(0, before.getRetryCount()));
        assertTrue(!after.getNextRetryAt().isBefore(asked.plus(interval).minusSeconds(2))
                        && !after.getNextRetryAt().isAfter(Instant.now().plus(interval).plusSeconds(2)),
                "deferred by the same backoff interval, was " + after.getNextRetryAt());
    }

    @Test
    void releasingTheHoldLetsTheRetryRunAndBillsItAsUsual() {
        TaskRef ref = retryWaiting("58", "58-2");
        int retries = hot(ref).getRetryCount();
        ledger.setPartitionHoldFilter(taskType -> Set.of("58"));
        assertEquals(ClaimOutcome.LOST, ledger.claim(ref));

        ledger.setPartitionHoldFilter(PartitionHoldFilter.NONE);
        assertEquals(ClaimOutcome.WON, ledger.claim(ref));
        assertEquals(retries + 1, hot(ref).getRetryCount(), "the retry is billed once, when it actually runs");
    }

    @Test
    void firstExecutionOfAHeldPartitionStillRuns() {
        TaskRef ref = new TaskRef("T", "58-fresh", "58");
        ledger.enqueue(ref);
        promoter.setPartitionHoldFilter(PartitionHoldFilter.NONE);   // promoted before the hold
        promoter.promote("T", Instant.now(), 100);
        ledger.setPartitionHoldFilter(taskType -> Set.of("58"));

        assertEquals(ClaimOutcome.WON, ledger.claim(ref), "already promoted first executions finish");
    }

    @Test
    void retriesOfOtherPartitionsAreNotHeld() {
        TaskRef ref = retryWaiting("59", "59-1");
        ledger.setPartitionHoldFilter(taskType -> Set.of("58"));
        assertEquals(ClaimOutcome.WON, ledger.claim(ref));
    }

    @Test
    void failingFilterTreatsThePartitionAsNotHeld() {
        TaskRef ref = retryWaiting("58", "58-3");
        ledger.setPartitionHoldFilter(taskType -> {
            throw new IllegalStateException("cache unavailable");
        });
        assertEquals(ClaimOutcome.WON, ledger.claim(ref));
    }
}

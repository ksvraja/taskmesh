package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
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

/**
 * Nothing of a held partition is polled or counted as claimable (2026-12-04): first executions and
 * retries alike stay untouched in tm_in_flight until the hold lifts. The hold is per task type, a
 * failing filter holds nothing, and a direct claim is never refused for a hold.
 */
@DataJpaTest
class PartitionedTaskLedgerHoldTest {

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
        ledger.setTaskTypes(List.of("T", "U"));
        promoter = new JpaBacklogPromoter(taskRepository, inFlightRepository, tx, ledger, "node-1", 500, 1000);
    }

    private TaskRef promoted(String type, String partition, String id) {
        TaskRef ref = new TaskRef(type, id, partition);
        ledger.enqueue(ref);
        promoter.promote(type, Instant.now(), 100);
        return ref;
    }

    private TmInFlightEntity hot(TaskRef ref) {
        return inFlightRepository.findById(new TaskId(ref.taskType(), ref.taskId())).orElseThrow();
    }

    private static List<String> ids(List<TaskRef> refs) {
        return refs.stream().map(TaskRef::taskId).sorted().toList();
    }

    @Test
    void aHeldPartitionsFirstExecutionsAreNotPolled() {
        promoted("T", "58", "58-1");
        promoted("T", "59", "59-1");
        ledger.setPartitionHoldFilter(type -> Set.of("58"));
        Instant now = Instant.now();

        assertTrue(ledger.pullPendingInPartition(now, "58", 10).isEmpty());
        assertEquals(List.of("59-1"), ids(ledger.pullPendingExcludingPartitions(now, List.of(), 10)));
        assertEquals(List.of("59-1"), ids(ledger.pullPending(now, 10)));
    }

    @Test
    void aHeldPartitionsRetryIsNotPolledAndItsRowIsUntouched() {
        TaskRef ref = promoted("T", "58", "58-r");
        assertEquals(ClaimOutcome.WON, ledger.claim(ref));
        ledger.release(ref, ReleaseRequest.retry("BOOM", "first failure"));
        TmInFlightEntity before = hot(ref);
        ledger.setPartitionHoldFilter(type -> Set.of("58"));

        Instant later = before.getNextRetryAt().plusSeconds(1);   // past its backoff
        assertTrue(ledger.pullPendingInPartition(later, "58", 10).isEmpty());

        TmInFlightEntity after = hot(ref);
        assertEquals(TaskStatus.RELEASED, after.getStatus());
        assertEquals(before.getRetryCount(), after.getRetryCount());
        assertEquals(before.getNextRetryAt(), after.getNextRetryAt(), "nothing is written for a hold");
    }

    @Test
    void releasingTheHoldPollsThemAgain() {
        promoted("T", "58", "58-2");
        ledger.setPartitionHoldFilter(type -> Set.of("58"));
        assertTrue(ledger.pullPendingInPartition(Instant.now(), "58", 10).isEmpty());

        ledger.setPartitionHoldFilter(PartitionHoldFilter.NONE);
        assertEquals(List.of("58-2"), ids(ledger.pullPendingInPartition(Instant.now(), "58", 10)));
    }

    @Test
    void theHoldIsPerTaskType() {
        promoted("T", "58", "58-t");
        promoted("U", "58", "58-u");
        ledger.setPartitionHoldFilter(type -> "T".equals(type) ? Set.of("58") : Set.of());

        assertEquals(List.of("58-u"), ids(ledger.pullPendingInPartition(Instant.now(), "58", 10)));
        assertTrue(ledger.isHeld(new TaskRef("T", "58-t", "58")));
        assertFalse(ledger.isHeld(new TaskRef("U", "58-u", "58")));
    }

    @Test
    void claimableCountsLeaveHeldPartitionsOut() {
        promoted("T", "58", "58-c1");
        promoted("T", "58", "58-c2");
        promoted("T", "59", "59-c1");
        ledger.setPartitionHoldFilter(type -> Set.of("58"));
        Instant now = Instant.now();

        assertEquals(1, ledger.countClaimable(now), "the promoter must not see a held backlog as work waiting here");
        assertFalse(ledger.countClaimableByPartition(now).keySet().stream().anyMatch(k -> k.contains("58")));
    }

    @Test
    void aFailingFilterHoldsNothing() {
        promoted("T", "58", "58-f");
        ledger.setPartitionHoldFilter(type -> {
            throw new IllegalStateException("cache unavailable");
        });
        assertEquals(List.of("58-f"), ids(ledger.pullPendingInPartition(Instant.now(), "58", 10)));
    }

    @Test
    void aDirectClaimIsNeverRefusedForAHold() {
        TaskRef ref = promoted("T", "58", "58-d");
        ledger.setPartitionHoldFilter(type -> Set.of("58"));
        assertEquals(ClaimOutcome.WON, ledger.claim(ref), "operator re-run and priority push bypass the hold");
    }

    @Test
    void aHoldReleaseYieldsUntilItsTimeAndTheNextClaimIsFree() {
        TaskRef ref = promoted("T", "59", "59-h");
        assertEquals(ClaimOutcome.WON, ledger.claim(ref));
        int charged = hot(ref).getRetryCount();
        Instant until = Instant.now().plusSeconds(120);

        ledger.release(ref, ReleaseRequest.heldUntil("HELD", until));
        TmInFlightEntity held = hot(ref);
        assertEquals(TaskStatus.YIELDED, held.getStatus());
        assertTrue(Math.abs(Duration.between(until, held.getNextRetryAt()).toMillis()) < 5);
        assertTrue(ledger.pullPendingInPartition(Instant.now(), "59", 10).isEmpty(), "not claimable before its time");
        assertEquals(List.of("59-h"), ids(ledger.pullPendingInPartition(until.plusSeconds(1), "59", 10)));

        assertEquals(ClaimOutcome.WON, ledger.claim(ref));
        assertEquals(charged, hot(ref).getRetryCount(), "the claim after a hold charges nothing");
    }
}

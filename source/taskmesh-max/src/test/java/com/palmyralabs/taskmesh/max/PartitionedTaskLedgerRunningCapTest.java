package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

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
 * Shares per partition (2026-12-01, shares and overflow 2026-12-02): a slow partition cannot fill
 * the node's slots with work already in flight while other partitions have work; with no other
 * work left, it takes the rest (work-conserving).
 */
@DataJpaTest
class PartitionedTaskLedgerRunningCapTest {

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
        for (int i = 0; i < 10; i++) {
            ledger.enqueue(new TaskRef("T", "SLOW-" + i, "SLOW"));
            ledger.enqueue(new TaskRef("T", "FAST-" + i, "FAST"));
        }
        for (int i = 10; i < 50; i++) {
            ledger.enqueue(new TaskRef("T", "FAST-" + i, "FAST"));
        }
        promoter.promote("T", Instant.now(), 100);
        // SLOW's share is 2 slots; FAST has no limit. FAST has more rows than a page of 20, so the
        // share is never relaxed by the overflow in these tests unless one says so.
        ledger.setPartitionWeights(new PartitionWeights() {
            @Override
            public int maxRunning(String taskType, String partitionKey) {
                return "SLOW".equals(partitionKey) ? 2 : Integer.MAX_VALUE;
            }
        });
    }

    private static long count(List<TaskRef> rows, String partition) {
        return rows.stream().filter(r -> r.partitionKey().equals(partition)).count();
    }

    /**
     * A capped partition's older rows crowd the page (2026-12-02 two-node bench: throughput fell to
     * ~10% while the other partitions' rows waited): the room check keeps 2 of them, and the
     * rest of the page must still fill from the other partitions.
     */
    @Test
    void aPageCrowdedByACappedPartitionStillFillsFromTheOthers() {
        Instant t0 = Instant.now().minusSeconds(60);
        for (int i = 0; i < 30; i++) {
            ledger.enqueue(new TaskRef("C", "CROWD-" + i, "CROWD"));
        }
        promoter.promote("C", t0, 30);   // older: sorts first
        for (int i = 0; i < 10; i++) {
            ledger.enqueue(new TaskRef("C", "OTHER-" + i, "OTHER"));
        }
        promoter.promote("C", t0.plusSeconds(30), 10);
        ledger.setPartitionWeights(new PartitionWeights() {
            @Override
            public int maxRunning(String taskType, String partitionKey) {
                return "CROWD".equals(partitionKey) ? 2 : Integer.MAX_VALUE;
            }
        });

        List<TaskRef> page = ledger.pullPending(Instant.now(), 16).stream()
                .filter(r -> r.taskType().equals("C")).toList();
        assertEquals(2, count(page, "CROWD"), "share 2: room for 2");
        assertEquals(10, count(page, "OTHER"), "the rest of the page fills from the other partition");
    }

    /**
     * Node A on the two-node bench (2026-12-02): SLOW runs 5 of its cap 6 with older rows queued,
     * DOWN is at its cap, HEALTHY's rows are newer. The page is mostly SLOW's own running rows and
     * its queue; HEALTHY must still be handed out.
     */
    @Test
    void ownRunningRowsAndANearlyFullPartitionDoNotStarveANewerHealthyOne() {
        Instant t0 = Instant.now().minusSeconds(120);
        for (int i = 0; i < 40; i++) {
            ledger.enqueue(new TaskRef("N", "SLOWX-" + i, "SLOWX"));
            ledger.enqueue(new TaskRef("N", "DOWN-" + i, "DOWN"));
        }
        promoter.promote("N", t0, 80);
        for (int i = 0; i < 30; i++) {
            ledger.enqueue(new TaskRef("N", "HEALTHY-" + i, "HEALTHY"));
        }
        promoter.promote("N", t0.plusSeconds(60), 30);
        ledger.setPartitionWeights(new PartitionWeights() {
            @Override
            public int maxRunning(String taskType, String partitionKey) {
                return switch (partitionKey) {
                    case "SLOWX" -> 6;
                    case "DOWN" -> 2;
                    default -> Integer.MAX_VALUE;
                };
            }
        });
        int claimedSlow = 0;
        int claimedDown = 0;
        for (TaskRef r : ledger.pullPending(Instant.now(), 100)) {
            if (r.partitionKey().equals("SLOWX") && claimedSlow < 5 && ledger.claim(r) == ClaimOutcome.WON) {
                claimedSlow++;
            }
            if (r.partitionKey().equals("DOWN") && claimedDown < 2 && ledger.claim(r) == ClaimOutcome.WON) {
                claimedDown++;
            }
        }
        assertEquals(5, claimedSlow);
        assertEquals(2, claimedDown);
        List<TaskRef> page = ledger.pullPending(Instant.now(), 16).stream().filter(r -> r.taskType().equals("N")).toList();
        System.out.println("[nodeA] page=" + page.stream().map(TaskRef::partitionKey).toList());
        assertTrue(count(page, "HEALTHY") >= 8, "HEALTHY handed out: " + count(page, "HEALTHY"));
    }

    /**
     * Run 6 on the two-node bench (2026-12-02): two capped partitions ahead in the order (SLOW2 and
     * DOWN2, both with old rows) and a newer healthy one. The page is SLOW2's, the single refill is
     * DOWN2's, and HEALTHY2 gets nothing — ~17 tasks a poll and idle workers. The refill loop looks
     * past both.
     */
    @Test
    void twoCappedPartitionsAheadStillLeaveRoomForAHealthyOne() {
        Instant t0 = Instant.now().minusSeconds(180);
        for (int i = 0; i < 80; i++) {
            ledger.enqueue(new TaskRef("M", "SLOW2-" + i, "SLOW2"));
        }
        promoter.promote("M", t0, 80);
        for (int i = 0; i < 80; i++) {
            ledger.enqueue(new TaskRef("M", "DOWN2-" + i, "DOWN2"));
        }
        promoter.promote("M", t0.plusSeconds(60), 80);
        for (int i = 0; i < 80; i++) {
            ledger.enqueue(new TaskRef("M", "HEALTHY2-" + i, "HEALTHY2"));
        }
        promoter.promote("M", t0.plusSeconds(120), 80);
        ledger.setPartitionWeights(new PartitionWeights() {
            @Override
            public int maxRunning(String taskType, String partitionKey) {
                return switch (partitionKey) {
                    case "SLOW2" -> 11;
                    case "DOWN2" -> 6;
                    default -> Integer.MAX_VALUE;
                };
            }
        });
        List<TaskRef> page = ledger.pullPending(Instant.now(), 59).stream().filter(r -> r.taskType().equals("M")).toList();
        System.out.println("[run6] page=" + page.stream().collect(java.util.stream.Collectors.groupingBy(
                TaskRef::partitionKey, java.util.stream.Collectors.counting())));
        assertEquals(11, count(page, "SLOW2"));
        assertEquals(6, count(page, "DOWN2"));
        assertEquals(42, count(page, "HEALTHY2"), "the rest of the page from the healthy partition");
    }

    /**
     * Tasks handed out but still waiting in the execution queue use up their partition's room
     * (2026-12-02): a second poll before any claim hands SLOW nothing more.
     */
    @Test
    void tasksWaitingInTheQueueUseUpTheRoom() {
        List<TaskRef> first = ledger.pullPending(Instant.now(), 20);
        assertEquals(2, count(first, "SLOW"));
        List<TaskRef> second = ledger.pullPending(Instant.now(), 20);
        assertEquals(0, count(second, "SLOW"), "2 waiting = cap 2: SLOW is full and left out of the page");
        List<TaskRef> slow = first.stream().filter(r -> r.partitionKey().equals("SLOW")).toList();
        ledger.claim(slow.get(0));
        ledger.release(slow.get(0), ReleaseRequest.completed());
        List<TaskRef> third = ledger.pullPending(Instant.now(), 20);
        assertEquals(1, third.stream().filter(r -> r.partitionKey().equals("SLOW") && !first.contains(r)).count(),
                "one picked up and done, one still waiting: room for one new");
    }

    @Test
    void aPollHandsOutNoMoreThanThePartitionsRoom() {
        List<TaskRef> page = ledger.pullPending(Instant.now(), 20);
        assertEquals(2, count(page, "SLOW"), "share 2, none running: room for 2");
        assertEquals(18, count(page, "FAST"), "no limit: the rest of the page");
    }

    /** Work-conserving (2026-12-02): FAST runs out, so SLOW's rows beyond its share fill the page. */
    @Test
    void whenTheOthersRunOutTheRowsBeyondAShareFillThePage() {
        List<TaskRef> page = ledger.pullPending(Instant.now(), 100);
        assertEquals(50, count(page, "FAST"));
        assertEquals(10, count(page, "SLOW"), "nothing else left: all of SLOW, not just its share");
    }

    @Test
    void aPartitionAtItsShareIsLeftOutButAClaimIsNeverRefused() {
        List<TaskRef> page = ledger.pullPending(Instant.now(), 20);
        List<TaskRef> slow = page.stream().filter(r -> r.partitionKey().equals("SLOW")).toList();
        assertEquals(ClaimOutcome.WON, ledger.claim(slow.get(0)));
        assertEquals(ClaimOutcome.WON, ledger.claim(slow.get(1)));

        List<TaskRef> next = ledger.pullPending(Instant.now(), 20);
        assertEquals(0, count(next, "SLOW"), "at its share: not in the page at all");
        assertEquals(20, count(next, "FAST"));

        TaskRef third = new TaskRef("T", "SLOW-9", "SLOW");
        TaskRef anyThird = slow.contains(third) ? new TaskRef("T", "SLOW-8", "SLOW") : third;
        assertEquals(ClaimOutcome.WON, ledger.claim(anyThird), "a row once handed out runs: no cap at claim");
    }

    @Test
    void releasingOneGivesTheRoomBack() {
        List<TaskRef> page = ledger.pullPending(Instant.now(), 20);
        List<TaskRef> slow = page.stream().filter(r -> r.partitionKey().equals("SLOW")).toList();
        ledger.claim(slow.get(0));
        ledger.claim(slow.get(1));
        ledger.release(slow.get(0), ReleaseRequest.completed());

        List<TaskRef> next = ledger.pullPending(Instant.now(), 20);
        assertEquals(1, count(next.stream().filter(r -> !r.equals(slow.get(1))).toList(), "SLOW"),
                "one running, share 2: room for one more (the running one aside)");
    }

    /**
     * kill -9 and restart under the same node id: the previous process's CLAIMED rows must neither
     * count as running here nor be kept out of the page — they are reclaimed (2026-12-01 deadlock).
     */
    @Test
    void claimsLeftByAPreviousProcessOfThisNodeDoNotCapThePartition() {
        List<TaskRef> page = ledger.pullPending(Instant.now(), 100);
        List<TaskRef> slow = page.stream().filter(r -> r.partitionKey().equals("SLOW")).toList();
        assertEquals(ClaimOutcome.WON, ledger.claim(slow.get(0)));
        assertEquals(ClaimOutcome.WON, ledger.claim(slow.get(1)));   // the "dead" process holds the cap

        PartitionedTaskLedger restarted = new PartitionedTaskLedger(taskRepository, inFlightRepository,
                new TransactionTemplate(transactionManager), () -> "node-1",
                new ExponentialBackoffRetryPolicy(10, Duration.ofMinutes(1), Duration.ofHours(1)),
                Duration.ofMinutes(5), Duration.ofSeconds(30), Duration.ofSeconds(60),
                Duration.ofMinutes(10), Duration.ofSeconds(60));
        restarted.setPartitionWeights(new PartitionWeights() {
            @Override
            public int maxRunning(String taskType, String partitionKey) {
                return "SLOW".equals(partitionKey) ? 2 : Integer.MAX_VALUE;
            }
        });
        List<TaskRef> next = restarted.pullPending(Instant.now(), 100);
        assertTrue(next.contains(slow.get(0)), "the stale claim is offered again, not hidden behind a cap");
        assertEquals(ClaimOutcome.WON, restarted.claim(slow.get(0)), "and this process can reclaim it");
    }

    @Test
    void withoutWeightsNothingIsCapped() {
        ledger.setPartitionWeights(null);
        List<TaskRef> page = ledger.pullPending(Instant.now(), 100);
        assertEquals(Map.of("SLOW", 10L, "FAST", 50L), Map.of("SLOW", count(page, "SLOW"), "FAST", count(page, "FAST")));
    }
}

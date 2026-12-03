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

import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.api.TaskRef;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/**
 * Promotion lays each chunk out by partition weight (2026-12-02): S2 on the bench had one partition's
 * older rows stocked as a block, so the poller's oldest-first page held only that partition.
 */
@DataJpaTest
class PromotionInterleaveTest {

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

    private static String partitions(List<TaskRef> refs) {
        StringBuilder sb = new StringBuilder();
        refs.forEach(r -> sb.append(r.partitionKey()));
        return sb.toString();
    }

    @Test
    void anOlderBlockIsStockedMixedWithTheNewerPartition() {
        for (int i = 0; i < 20; i++) {
            ledger.enqueue(new TaskRef("I", "A-" + i, "A"));   // all of A first: older
        }
        for (int i = 0; i < 20; i++) {
            ledger.enqueue(new TaskRef("I", "B-" + i, "B"));
        }
        PartitionWeights equal = new PartitionWeights() {
            @Override
            public Map<String, Double> weighted(String taskType) {
                return Map.of("A", 1.0, "B", 1.0);
            }
        };
        promoter.setPartitionWeights(equal);
        promoter.promote("I", Instant.now().minusSeconds(1), 100);

        List<TaskRef> page = ledger.pullPending(Instant.now(), 10);
        String order = partitions(page);
        assertEquals(10, page.size());
        assertEquals(5, order.chars().filter(c -> c == 'A').count(), "half of the oldest page each: " + order);
        assertTrue(!order.contains("AAA") && !order.contains("BBB"), "interleaved, not blocks: " + order);
    }

    @Test
    void eachPartitionKeepsItsOwnSubmissionOrder() {
        for (int i = 0; i < 6; i++) {
            ledger.enqueue(new TaskRef("J", "A-" + i, "A"));
            ledger.enqueue(new TaskRef("J", "B-" + i, "B"));
        }
        promoter.promote("J", Instant.now().minusSeconds(1), 100);
        List<String> a = ledger.pullPending(Instant.now(), 12).stream()
                .filter(r -> r.partitionKey().equals("A")).map(TaskRef::taskId).toList();
        assertEquals(List.of("A-0", "A-1", "A-2", "A-3", "A-4", "A-5"), a);
    }
}

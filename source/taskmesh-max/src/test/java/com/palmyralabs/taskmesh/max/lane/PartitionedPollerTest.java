package com.palmyralabs.taskmesh.max.lane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import com.palmyralabs.taskmesh.api.TaskRef;

/**
 * The partitioned poller against an in-memory "table": a list of claimable rows per partition,
 * oldest first. Rows handed to the queue stay in the table (as they do in tm_in_flight until
 * claimed), so the held + want sizing is exercised for real.
 */
class PartitionedPollerTest {

    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);

    /** Claimable rows by partition, oldest first, plus a log of the queries made. */
    static final class FakeTable implements PartitionedPoller.ClaimableSource {
        final Map<String, List<TaskRef>> rows = new LinkedHashMap<>();
        final List<String> queries = new ArrayList<>();

        void add(String partition, int n) {
            List<TaskRef> list = rows.computeIfAbsent(partition, k -> new ArrayList<>());
            int start = list.size();
            for (int i = 0; i < n; i++) {
                list.add(new TaskRef("T", partition + "-" + (start + i), partition));
            }
        }

        @Override
        public List<TaskRef> inPartition(Instant now, String partitionKey, int limit) {
            queries.add(partitionKey + ":" + limit);
            List<TaskRef> list = rows.getOrDefault(partitionKey, List.of());
            return new ArrayList<>(list.subList(0, Math.min(limit, list.size())));
        }

        @Override
        public List<TaskRef> excluding(Instant now, Collection<String> partitionKeys, int limit) {
            queries.add("rest-" + new java.util.TreeSet<>(partitionKeys) + ":" + limit);
            // Oldest first across partitions: by insertion order of partitions, then rows.
            List<TaskRef> out = new ArrayList<>();
            for (Map.Entry<String, List<TaskRef>> e : rows.entrySet()) {
                if (partitionKeys.contains(e.getKey())) {
                    continue;
                }
                for (TaskRef r : e.getValue()) {
                    if (out.size() >= limit) {
                        return out;
                    }
                    out.add(r);
                }
            }
            return out;
        }
    }

    private final FakeTable table = new FakeTable();
    private final Set<TaskRef> inFlight = new HashSet<>();

    private PartitionedExecutionQueue queue(int depth) {
        return new PartitionedExecutionQueue(depth, 2, 64);
    }

    private PartitionedPoller poller(PartitionedExecutionQueue q) {
        // cold rate 1 task / 3 s per thread, horizon 30 s: an allotment of 2 wants 20 rows
        return new PartitionedPoller(q, table, 3.0, 30.0, 50, 10_000, "node-1");
    }

    /** The engine's submit: dedup, then into the queue. */
    private boolean submit(PartitionedExecutionQueue q, TaskRef r) {
        if (!inFlight.add(r)) {
            return false;
        }
        boolean ok = q.offer(new PartitionedTask(r, () -> { }));
        if (!ok) {
            inFlight.remove(r);
        }
        return ok;
    }

    private static int queued(PartitionedExecutionQueue q, String key) {
        return q.snapshot().stream().filter(s -> s.partitionKey().equals(key))
                .mapToInt(PartitionSnapshot::queued).findFirst().orElse(0);
    }

    @Test
    void theFirstPollDiscoversPartitionsThroughTheSharedQuery() {
        table.add("A", 100);
        table.add("B", 100);
        PartitionedExecutionQueue q = queue(50);
        PartitionedPoller poller = poller(q);
        poller.poll(Instant.now(), 0, r -> submit(q, r));
        // Nothing known: shared queries only, each partition capped at the cold want (20), a
        // partition seen in one query excluded from the next.
        assertEquals(List.of("rest-[]:50", "rest-[A]:30", "rest-[A, B]:10"), table.queries);
        assertEquals(20, queued(q, "A"));
        assertEquals(20, queued(q, "B"));
    }

    @Test
    void aPartitionBehindAnotherBacklogIsStillFound() {
        table.add("A", 1000);   // every oldest row is A's
        table.add("B", 10);
        table.add("C", 10);
        PartitionedExecutionQueue q = queue(512);
        PartitionedPoller poller = poller(q);
        long delay = poller.poll(Instant.now(), 0, r -> submit(q, r));
        assertEquals(20, queued(q, "A"), "capped at the cold want, not the whole room");
        assertEquals(10, queued(q, "B"));
        assertEquals(10, queued(q, "C"));
        assertTrue(table.queries.size() <= PartitionedPoller.QUERIES_PER_POLL, table.queries.toString());
        assertTrue(delay >= 50, "a normal delay: nothing left hidden");
    }

    @Test
    void aNewPartitionIsFoundWhileManyKnownOnesAreBusy() {
        PartitionedExecutionQueue q = queue(1000);
        for (String p : List.of("P1", "P2", "P3", "P4", "P5", "P6")) {
            table.add(p, 500);
            q.offer(new PartitionedTask(new TaskRef("T", "seed-" + p, p), () -> { }));
        }
        q.clearQueued();
        table.add("NEW", 5);    // newest rows, behind 3000 older ones
        PartitionedPoller poller = poller(q);
        poller.poll(Instant.now(), 0, r -> submit(q, r));
        poller.poll(Instant.now(), SECOND, r -> submit(q, r));
        assertEquals(5, queued(q, "NEW"), "found within two polls: " + table.queries);
    }

    @Test
    void aSecondPollTopsUpEachKnownPartitionWithItsOwnQuery() {
        table.add("A", 5);
        table.add("B", 100);
        PartitionedExecutionQueue q = queue(200);
        PartitionedPoller poller = poller(q);
        poller.poll(Instant.now(), 0, r -> submit(q, r));   // discovers A (5) and B (100)
        assertEquals(5, queued(q, "A"));
        table.queries.clear();
        q.clearQueued();
        inFlight.clear();
        poller.poll(Instant.now(), SECOND, r -> submit(q, r));
        // Each wants 20 (cold rate x allotment 2 x 30 s); each query asks held (0) + want.
        assertTrue(table.queries.contains("A:20"), table.queries.toString());
        assertTrue(table.queries.contains("B:20"), table.queries.toString());
        assertEquals(5, queued(q, "A"));
        assertEquals(20, queued(q, "B"));
    }

    @Test
    void aDedicatedQueryAsksForWhatItAlreadyHoldsPlusWhatItWants() {
        table.add("A", 100);
        PartitionedExecutionQueue q = queue(200);
        PartitionedPoller poller = poller(q);
        poller.poll(Instant.now(), 0, r -> submit(q, r));   // A holds 100? no: depth 200, rest query takes all 100
        int held = queued(q, "A");
        table.queries.clear();
        poller.poll(Instant.now(), SECOND, r -> submit(q, r));
        // Already holds more than its want: no dedicated query, the rest query asks only for others' room.
        assertFalse(table.queries.stream().anyMatch(s -> s.startsWith("A:")), table.queries.toString());
        assertEquals(held, queued(q, "A"));
    }

    @Test
    void whenRoomIsShortItIsSharedByWantNotTakenOldestFirst() {
        table.add("BIG", 1000);   // oldest rows all belong to BIG
        table.add("SMALL", 1000);
        PartitionedExecutionQueue q = queue(40);
        PartitionedPoller poller = poller(q);
        // Make both partitions known with nothing queued.
        q.offer(new PartitionedTask(new TaskRef("T", "x", "BIG"), () -> { }));
        q.offer(new PartitionedTask(new TaskRef("T", "y", "SMALL"), () -> { }));
        q.clearQueued();
        poller.poll(Instant.now(), 0, r -> submit(q, r));
        // Both want 20 (equal allotment, cold rate); room 40 less the discovery reserve (10): an
        // even split, not 30 for BIG.
        assertEquals(15, queued(q, "BIG"));
        assertEquals(15, queued(q, "SMALL"));
    }

    @Test
    void aNewPartitionIsFoundWhenKnownOnesWantAllTheRoom() {
        table.add("A", 1000);
        table.add("B", 1000);
        table.add("NEW", 5);   // newest rows
        PartitionedExecutionQueue q = queue(40);
        q.offer(new PartitionedTask(new TaskRef("T", "x", "A"), () -> { }));
        q.offer(new PartitionedTask(new TaskRef("T", "y", "B"), () -> { }));
        q.clearQueued();
        PartitionedPoller poller = poller(q);
        poller.poll(Instant.now(), 0, r -> submit(q, r));
        // A and B want 20 each = the whole room; the reserve still lets the shared query run.
        assertEquals(5, queued(q, "NEW"), table.queries.toString());
        assertEquals(15, queued(q, "A"));
        assertEquals(15, queued(q, "B"));
    }

    @Test
    void onlyTheFourNeediestPartitionsGetTheirOwnQuery() {
        PartitionedExecutionQueue q = queue(1000);
        for (String p : List.of("P1", "P2", "P3", "P4", "P5", "P6")) {
            table.add(p, 50);
            q.offer(new PartitionedTask(new TaskRef("T", "seed-" + p, p), () -> { }));
        }
        q.clearQueued();
        PartitionedPoller poller = poller(q);
        poller.poll(Instant.now(), 0, r -> submit(q, r));
        long dedicated = table.queries.stream().filter(s -> !s.startsWith("rest")).count();
        assertEquals(PartitionedPoller.DEDICATED_QUERIES, dedicated, table.queries.toString());
        assertEquals(1, table.queries.stream().filter(s -> s.startsWith("rest")).count());
        for (String p : List.of("P1", "P2", "P3", "P4", "P5", "P6")) {
            assertTrue(queued(q, p) > 0, p + " got nothing: " + table.queries);
        }
    }

    @Test
    void anEmptyPartitionGetsADedicatedQueryBeforeFullerOnes() {
        PartitionedExecutionQueue q = queue(1000);
        for (String p : List.of("P1", "P2", "P3", "P4", "P5", "P6")) {
            table.add(p, 50);
            q.offer(new PartitionedTask(new TaskRef("T", "seed-" + p, p), () -> { }));
        }
        q.clearQueued();
        for (String p : List.of("P1", "P2", "P3", "P4", "P5")) {
            q.offer(new PartitionedTask(new TaskRef("T", "stock-" + p, p), () -> { }));   // 1 queued each
        }
        PartitionedPoller poller = poller(q);
        poller.poll(Instant.now(), 0, r -> submit(q, r));
        assertTrue(table.queries.stream().anyMatch(s -> s.startsWith("P6:")),
                "P6 holds nothing: it is among the four dedicated queries " + table.queries);
    }

    @Test
    void aPartitionWhoseQueryComesBackShortIsLeftToTheSharedQuery() {
        table.add("A", 3);
        PartitionedExecutionQueue q = queue(100);
        q.offer(new PartitionedTask(new TaskRef("T", "seed", "A"), () -> { }));
        q.clearQueued();
        PartitionedPoller poller = poller(q);
        poller.poll(Instant.now(), 0, r -> submit(q, r));
        assertTrue(table.queries.contains("A:20"), table.queries.toString());
        table.queries.clear();
        poller.poll(Instant.now(), SECOND, r -> submit(q, r));
        assertFalse(table.queries.stream().anyMatch(s -> s.startsWith("A:")),
                "exhausted for " + PartitionedPoller.EXHAUSTED_SECONDS + " s: " + table.queries);
    }

    @Test
    void theRateFollowsWhatThePartitionsThreadsActuallyDrain() {
        PartitionedExecutionQueue q = queue(1000);
        PartitionedPoller poller = poller(q);
        table.add("A", 1000);
        poller.poll(Instant.now(), 0, r -> submit(q, r));
        assertEquals(1.0 / 3.0, poller.perThreadRate("A"), 1e-9, "unmeasured: the cold estimate");
    }
}

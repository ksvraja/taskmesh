package com.palmyralabs.taskmesh.max.lane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.palmyralabs.taskmesh.api.TaskRef;

/**
 * The partitioned queue's routing, with real threads standing in for workers: each {@link Worker} is
 * one thread, so its partition thread-local behaves as a pool worker's would. A taken task is held
 * (counted as running) until the test finishes it, on the same thread.
 */
class PartitionedExecutionQueueTest {

    private final List<Worker> workers = new ArrayList<>();

    @AfterEach
    void tearDown() {
        workers.forEach(Worker::close);
    }

    /** One worker thread; take() / finish() run on it. */
    private final class Worker implements AutoCloseable {
        private final ExecutorService thread = Executors.newSingleThreadExecutor();
        private final PartitionedExecutionQueue queue;
        private Runnable holding;

        Worker(PartitionedExecutionQueue queue) {
            this.queue = queue;
            workers.add(this);
        }

        /** Takes without waiting; returns the partition taken from, or null. */
        String take() throws Exception {
            Runnable r = thread.submit(() -> queue.poll(0, TimeUnit.MILLISECONDS)).get(5, TimeUnit.SECONDS);
            if (r == null) {
                return null;
            }
            holding = r;
            return "taken";
        }

        /** Runs the held task to completion (its partition slot frees). */
        String finish() throws Exception {
            Runnable r = holding;
            holding = null;
            return thread.submit(() -> {
                r.run();
                return lastRun.get();
            }).get(5, TimeUnit.SECONDS);
        }

        @Override
        public void close() {
            thread.shutdownNow();
        }
    }

    private final ThreadLocal<String> lastRun = new ThreadLocal<>();

    private PartitionedTask task(String partition, String id) {
        return new PartitionedTask(new TaskRef("T", id, partition), () -> lastRun.set(partition));
    }

    private void fill(PartitionedExecutionQueue q, String partition, int n) {
        for (int i = 0; i < n; i++) {
            assertTrue(q.offer(task(partition, partition + "-" + i)));
        }
    }

    private static PartitionSnapshot of(PartitionedExecutionQueue q, String key) {
        return q.snapshot().stream().filter(s -> s.partitionKey().equals(key)).findFirst().orElseThrow();
    }

    @Test
    void aPartitionNeverRunsMoreThanItsAllotment() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 8);
        fill(q, "A", 5);
        Worker w1 = new Worker(q), w2 = new Worker(q), w3 = new Worker(q);
        assertNotNull(w1.take());
        assertNotNull(w2.take());
        assertNull(w3.take(), "A is at its allotment of 2: the third worker must not join");
        assertEquals(2, of(q, "A").active());
        assertEquals(3, of(q, "A").queued());
        assertTrue(of(q, "A").saturated());
    }

    @Test
    void aWorkerSticksToItsPartitionWhileItHasWorkAndRoom() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 8);
        fill(q, "A", 3);
        Worker w1 = new Worker(q);
        w1.take();
        fill(q, "B", 3);   // B has more need (0 of 2) but w1 stays on A
        assertEquals("A", w1.finish());
        w1.take();
        assertEquals("A", w1.finish());
    }

    @Test
    void aWorkerWhoseQueueRunsDryRoamsToAnotherPartition() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 8);
        fill(q, "A", 1);
        Worker w1 = new Worker(q);
        w1.take();
        fill(q, "B", 3);
        assertEquals("A", w1.finish());
        w1.take();   // A is empty: roam
        assertEquals("B", w1.finish());
    }

    @Test
    void roamingPrefersTheLowestActiveToAllotmentRatio() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 8);
        fill(q, "C", 10);
        Worker c1 = new Worker(q), c2 = new Worker(q), c3 = new Worker(q);
        c1.take();
        c2.take();   // C 2 of 2: saturated
        q.applyCycle(Map.of("C", 1), Integer.MAX_VALUE, 8, 8);
        c3.take();   // C 3 of 3
        q.applyCycle(Map.of("C", 1), Integer.MAX_VALUE, 8, 8);
        assertEquals(4, of(q, "C").allotment());
        fill(q, "B", 10);   // B 0 of 2, C 3 of 4
        Worker f1 = new Worker(q), f2 = new Worker(q), f3 = new Worker(q);
        f1.take();
        assertEquals(1, of(q, "B").active(), "0/2 beats 3/4");
        f2.take();
        assertEquals(2, of(q, "B").active(), "1/2 beats 3/4");
        f3.take();
        assertEquals(4, of(q, "C").active(), "B is full: C takes the last free worker");
    }

    @Test
    void aPartitionWithWorkAndNoThreadGetsOneDonatedFromAPartitionWithTwo() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 8);
        fill(q, "A", 10);
        Worker w1 = new Worker(q), w2 = new Worker(q);
        w1.take();
        w2.take();   // A: 2 of 2
        fill(q, "B", 3);   // B: work, no thread, nobody free
        assertEquals("A", w1.finish());
        w1.take();   // A still has work and room, but B is starved and A keeps w2
        assertEquals("B", w1.finish());
        assertEquals(1, of(q, "A").active());
    }

    @Test
    void thePartitionsLastThreadIsNeverDonated() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 8);
        fill(q, "A", 10);
        Worker w1 = new Worker(q);
        w1.take();
        fill(q, "B", 3);
        assertEquals("A", w1.finish());
        w1.take();   // A has no other thread: w1 stays
        assertEquals("A", w1.finish());
    }

    /** Fills {@code partition} and has {@code n} new workers take from it; returns them. */
    private List<Worker> run(PartitionedExecutionQueue q, String partition, int n) throws Exception {
        fill(q, partition, 10);
        List<Worker> ws = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            Worker w = new Worker(q);
            assertNotNull(w.take());
            ws.add(w);
        }
        assertEquals(n, of(q, partition).active());
        return ws;
    }

    @Test
    void aPartitionAboveTheAverageDonates() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 4, 8);
        List<Worker> a = run(q, "A", 3);
        run(q, "B", 1);
        fill(q, "C", 3);   // C starved; A 3, B 1: average 2
        assertEquals("A", a.get(0).finish());
        a.get(0).take();
        assertEquals("C", a.get(0).finish());
    }

    @Test
    void aPartitionBelowTheAverageKeepsItsWorkerWhileAnotherIsAbove() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 4, 8);
        List<Worker> b = run(q, "B", 4);
        List<Worker> a = run(q, "A", 2);
        fill(q, "C", 3);   // C starved; A 2, B 4: average 3
        assertEquals("A", a.get(0).finish());
        a.get(0).take();
        assertEquals("A", a.get(0).finish(), "A is below the average: B donates, not A");
        assertEquals("B", b.get(0).finish());
        b.get(0).take();
        assertEquals("C", b.get(0).finish());
    }

    @Test
    void whenAllRunTheSameTheCurrentOneYields() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 4, 8);
        List<Worker> a = run(q, "A", 2);
        run(q, "B", 2);
        fill(q, "C", 3);
        assertEquals("A", a.get(0).finish());
        a.get(0).take();
        assertEquals("C", a.get(0).finish());
    }

    @Test
    void allEqualAtOneThreadNobodyDonatesItsLast() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 4, 8);
        List<Worker> a = run(q, "A", 1);
        run(q, "B", 1);
        fill(q, "C", 3);
        assertEquals("A", a.get(0).finish());
        a.get(0).take();
        assertEquals("A", a.get(0).finish());
    }

    @Test
    void aReducedAllotmentSendsWorkersAwayAndParksThemWhenNothingElseFits() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 4, 8);
        List<Worker> a = run(q, "A", 4);
        q.applyCycle(Map.of("A", -2), Integer.MAX_VALUE, 4, 8);
        assertEquals(2, of(q, "A").allotment());
        a.get(0).finish();
        assertNull(a.get(0).take(), "A has no room and nothing else has work: park");
        a.get(1).finish();
        assertNull(a.get(1).take());
        assertEquals(2, of(q, "A").active());
        a.get(2).finish();
        assertNotNull(a.get(2).take(), "1 of 2: room again, it sticks");
        assertEquals(2, of(q, "A").active());
    }

    @Test
    void aParkedWorkerWakesWhenWorkArrives() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 8);
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try {
            Future<Runnable> waiting = thread.submit(q::take);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (q.parkedCount() == 0 && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertEquals(1, q.parkedCount());
            assertFalse(waiting.isDone());
            q.offer(task("A", "a1"));
            assertNotNull(waiting.get(5, TimeUnit.SECONDS));
        } finally {
            thread.shutdownNow();
        }
    }

    @Test
    void aParkedWorkerWakesWhenASlotFrees() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 1, 8);
        fill(q, "A", 3);
        Worker w1 = new Worker(q);
        w1.take();   // A 1 of 1
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try {
            Future<Runnable> waiting = thread.submit(q::take);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (q.parkedCount() == 0 && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertFalse(waiting.isDone());
            w1.finish();
            assertNotNull(waiting.get(5, TimeUnit.SECONDS), "the freed slot must wake the parked worker");
        } finally {
            thread.shutdownNow();
        }
    }

    @Test
    void depthHoldsPerPartitionAndInTotal() {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(3, 2, 8);
        assertTrue(q.offer(task("A", "a1")));
        assertTrue(q.offer(task("A", "a2")));
        assertTrue(q.offer(task("B", "b1")));
        assertFalse(q.offer(task("B", "b2")), "the total depth of 3 holds");
        assertEquals(3, q.size());
        assertEquals(3, q.clearQueued().size());
        assertEquals(0, q.size());
    }

    @Test
    void aPositiveStepAddsThatManyWhenSaturated() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 8);
        fill(q, "A", 10);
        new Worker(q).take();
        q.applyCycle(Map.of("A", 2), Integer.MAX_VALUE, 2, 8);
        assertEquals(2, of(q, "A").allotment(), "a step of two on an allotment it never filled is ignored");
        new Worker(q).take();   // 2 of 2: saturated
        q.applyCycle(Map.of("A", 2), Integer.MAX_VALUE, 2, 8);
        assertEquals(4, of(q, "A").allotment());
    }

    @Test
    void growthStopsAtThePoolCeilingAndGoesToTheSmallestAllotment() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 64);
        fill(q, "A", 10);
        fill(q, "B", 10);
        for (int i = 0; i < 4; i++) {
            new Worker(q).take();   // A 2/2 and B 2/2: both saturated
        }
        q.applyCycle(Map.of("A", 4, "B", 4), 10, 4, 10);   // pool ceiling 10, live allotments 4
        assertEquals(10, of(q, "A").allotment() + of(q, "B").allotment(), "6 of headroom, not 8");
        assertEquals(5, of(q, "A").allotment());
        assertEquals(5, of(q, "B").allotment());
    }

    @Test
    void growNeedsSaturationShrinkStopsAtTwo() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 8);
        fill(q, "A", 10);
        Worker w1 = new Worker(q);
        w1.take();   // 1 of 2: not saturated
        q.applyCycle(Map.of("A", 1), Integer.MAX_VALUE, 2, 8);
        assertEquals(2, of(q, "A").allotment(), "GROW on an allotment it never filled is ignored");
        Worker w2 = new Worker(q);
        w2.take();   // 2 of 2: saturated
        q.applyCycle(Map.of("A", 1), Integer.MAX_VALUE, 2, 8);
        assertEquals(3, of(q, "A").allotment());
        for (int i = 0; i < 5; i++) {
            q.applyCycle(Map.of("A", -1), Integer.MAX_VALUE, 2, 8);
        }
        assertEquals(PartitionedExecutionQueue.MIN_ALLOTMENT, of(q, "A").allotment());
    }

    @Test
    void thePoolFollowsTheSumOfLiveAllotments() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 64);
        for (String p : List.of("A", "B", "C", "D", "E")) {
            fill(q, p, 5);
        }
        // 5 live partitions x 2 = 10; from a pool of 2 the step is min(8, ceil((8 + 5) / 2)) = 7.
        assertEquals(9, q.applyCycle(Map.of(), Integer.MAX_VALUE, 2, 64));
        assertEquals(10, q.applyCycle(Map.of(), Integer.MAX_VALUE, 9, 64));
        // The target-side ceiling below the pool cuts at once.
        assertEquals(4, q.applyCycle(Map.of(), 4, 10, 64));
    }

    @Test
    void aDrainedPartitionStopsCountingAfterTheLiveWindow() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 64);
        fill(q, "A", 1);
        Worker w = new Worker(q);
        w.take();
        w.finish();   // A drained, took one task this cycle
        assertTrue(of(q, "A").live());
        q.applyCycle(Map.of(), Integer.MAX_VALUE, 2, 64);
        assertTrue(of(q, "A").live(), "took a task within the last cycle");
        q.applyCycle(Map.of(), Integer.MAX_VALUE, 2, 64);
        q.applyCycle(Map.of(), Integer.MAX_VALUE, 2, 64);
        assertFalse(of(q, "A").live());
        assertEquals(2, of(q, "A").allotment(), "its allotment is remembered");
    }

    @Test
    void nextPoolSizeSteps() {
        assertEquals(10, PartitionedExecutionQueue.nextPoolSize(10, 10, 5, Integer.MAX_VALUE));
        assertEquals(12, PartitionedExecutionQueue.nextPoolSize(10, 12, 5, Integer.MAX_VALUE), "clamped to the gap");
        assertEquals(18, PartitionedExecutionQueue.nextPoolSize(10, 20, 5, Integer.MAX_VALUE), "ceil((10+5)/2) = 8");
        assertEquals(14, PartitionedExecutionQueue.nextPoolSize(20, 10, 1, Integer.MAX_VALUE), "shrinks by the same rule: ceil((10+1)/2) = 6");
        assertEquals(6, PartitionedExecutionQueue.nextPoolSize(20, 6, 1, 6), "above the ceiling: straight to it");
    }

    @Test
    void aConfiguredMinimumIsBothTheFloorAndTheStart() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 64, 4);
        fill(q, "A", 1);
        assertEquals(4, of(q, "A").allotment(), "starts at the minimum when it is above the initial allotment");
        q.applyCycle(Map.of("A", -1), Integer.MAX_VALUE, 4, 64);
        assertEquals(4, of(q, "A").allotment(), "never shrinks below it");
    }

    @Test
    void aSingleStepGrowsOnlyASaturatedPartitionAndCutsAtOnce() throws Exception {
        PartitionedExecutionQueue q = new PartitionedExecutionQueue(100, 2, 64);
        assertEquals(2, q.stepOne("A", 1, 64), "not seen yet, not saturated: no growth");
        fill(q, "A", 4);
        Worker w1 = new Worker(q);
        Worker w2 = new Worker(q);
        w1.take();
        w2.take();
        assertEquals(3, q.stepOne("A", 1, 64), "filled its allotment: grows");
        assertEquals(3, q.stepOne("A", 1, 64), "must fill the new allotment first");
        assertEquals(2, q.stepOne("A", -5, 64), "a cut stops at the minimum");
        w1.finish();
        w2.finish();
    }
}

package com.palmyralabs.taskmesh.max.lane;

import java.util.AbstractQueue;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import com.palmyralabs.taskmesh.api.TaskRef;


/**
 * The partitioned execution queue (2026-12-03):
 * one queue per partition, each with a soft thread allotment — every partition behaves like it
 * has its own pool, without the threads being fixed to it.
 *
 * <p>Installed as the worker pool's work queue, like the engine's FIFO queue: a worker asks
 * for its next task by calling {@link #take()}, so all the routing happens on the worker's own
 * thread, which carries its partition in a thread-local.
 *
 * <h4>Taking a task</h4>
 * <ol>
 * <li><b>Donation</b>: a partition with work and no thread at all is served first — a worker moves
 *     there when its own partition keeps at least one other thread and runs more threads than the
 *     average partition with threads (or all run the same number).</li>
 * <li><b>Stick</b>: otherwise the worker takes from its own partition while it has work and room
 *     ({@code active < allotment}). A partition whose allotment was reduced below its threads has
 *     no room, so its workers leave as their tasks finish — to another partition, or to park.</li>
 * <li><b>Roam</b>: otherwise it joins the partition that needs it most — the lowest
 *     {@code active / allotment} among those with work and room; ties go to the larger shortfall,
 *     then the longer queue.</li>
 * <li><b>Park</b>: nothing fits — it drops its partition and waits for a task or a free slot.</li>
 * </ol>
 * A partition is never pushed past its allotment: that is the bulkhead. Moving is two counter
 * updates and a thread-local write.
 *
 * <h4>One lock</h4>
 * All state is guarded by one lock rather than per-field CAS. A worker takes a task every few
 * seconds, so the lock is cold; in exchange a decision sees one consistent picture, and parking
 * and waking cannot race (a wake-up is never lost between "nothing fits" and "wait").
 *
 * <h4>Capacity</h4>
 * Each partition's queue and all of them together are bounded by the same {@code depth}: the
 * total always holds, a single partition may use all of it.
 */
final class PartitionedExecutionQueue extends AbstractQueue<Runnable> implements BlockingQueue<Runnable> {

    /** A partition counts towards the pool while it took a task within this many cycles (default). */
    static final int LIVE_CYCLES = 2;

    /** Cycles in the live window: about 30 s of the caller's cycle (2026-12-04: the cycle is 5 s). */
    private volatile int liveCycles = LIVE_CYCLES;

    /** The worker's partition — the design's {@code _taskmesh_partition_key}. Null: none (parked or new). */
    private final ThreadLocal<Partition> taskmeshPartitionKey = new ThreadLocal<>();

    private final ReentrantLock lock = new ReentrantLock();
    /** Signalled when a task arrives, a slot frees up, or allotments change. */
    private final Condition available = lock.newCondition();
    /** Signalled when a task leaves the queue. */
    private final Condition notFull = lock.newCondition();

    private final int depth;
    /**
     * Default for the fewest threads SHRINK leaves a partition (decided 2026-12-03): at one thread a
     * partition yields too few latency samples to show its own recovery, so a shrunk partition stayed
     * down for minutes after its source was healthy again (bench FAILREC).
     */
    static final int MIN_ALLOTMENT = 2;

    private final int minAllotment;

    private final int initialAllotment;
    private final int maxAllotment;
    /** Never removed: a partition that drains keeps what it learned (its allotment). */
    private final Map<String, Partition> partitions = new LinkedHashMap<>();
    private int totalQueued;
    private int parked;

    /**
     * @param depth            the most tasks queued, per partition and in total
     * @param initialAllotment a new partition's allotment
     * @param maxAllotment     the most any partition may grow to (the pool's ceiling)
     */
    PartitionedExecutionQueue(int depth, int initialAllotment, int maxAllotment) {
        this(depth, initialAllotment, maxAllotment, Math.min(MIN_ALLOTMENT, initialAllotment));
    }

    /** @param minAllotment the fewest threads SHRINK leaves a partition */
    PartitionedExecutionQueue(int depth, int initialAllotment, int maxAllotment, int minAllotment) {
        if (depth < 1) {
            throw new IllegalArgumentException("depth must be positive, was " + depth);
        }
        this.depth = depth;
        this.maxAllotment = Math.max(1, maxAllotment);
        this.minAllotment = Math.max(1, Math.min(minAllotment, this.maxAllotment));
        this.initialAllotment = Math.max(this.minAllotment, Math.min(initialAllotment, this.maxAllotment));
    }

    /** One partition. Every field is guarded by the queue's lock. */
    private static final class Partition {
        final String key;
        final ArrayDeque<PartitionedTask> queue = new ArrayDeque<>();
        int allotment;
        int active;
        long taken;
        long takenAtLastCycle;
        boolean saturated;
        int idleCycles;

        Partition(String key, int allotment) {
            this.key = key;
            this.allotment = allotment;
        }

        boolean hasWork() {
            return !queue.isEmpty();
        }

        boolean hasRoom() {
            return active < allotment;
        }

        /** Counts towards the pool: took a task lately, or has work or threads right now. */
        boolean live(int liveCycles) {
            return active > 0 || !queue.isEmpty() || (taken > 0 && idleCycles < liveCycles);
        }

        PartitionSnapshot snapshot(int liveCycles) {
            return new PartitionSnapshot(key, allotment, active, queue.size(), taken, saturated, live(liveCycles));
        }
    }

    /**
     * Who needs a thread most: the lowest {@code active / allotment}, then the larger shortfall,
     * then the longer queue. Ratios compared by cross-multiplication — no division, no rounding.
     */
    private static final Comparator<Partition> MOST_NEEDED = (a, b) -> {
        int byRatio = Long.compare((long) a.active * b.allotment, (long) b.active * a.allotment);
        if (byRatio != 0) {
            return byRatio;
        }
        int byShortfall = Integer.compare(b.allotment - b.active, a.allotment - a.active);
        if (byShortfall != 0) {
            return byShortfall;
        }
        return Integer.compare(b.queue.size(), a.queue.size());
    };

    // ------------------------------------------------------------------ producer side

    /** Adds a task to its partition's queue; false when that queue or the whole queue is full. */
    @Override
    public boolean offer(Runnable runnable) {
        PartitionedTask task = asTask(runnable);
        lock.lock();
        try {
            return enqueueLocked(task);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean offer(Runnable runnable, long timeout, TimeUnit unit) throws InterruptedException {
        PartitionedTask task = asTask(runnable);
        long nanos = unit.toNanos(timeout);
        lock.lockInterruptibly();
        try {
            while (!enqueueLocked(task)) {
                if (nanos <= 0) {
                    return false;
                }
                nanos = notFull.awaitNanos(nanos);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void put(Runnable runnable) throws InterruptedException {
        PartitionedTask task = asTask(runnable);
        lock.lockInterruptibly();
        try {
            while (!enqueueLocked(task)) {
                notFull.await();
            }
        } finally {
            lock.unlock();
        }
    }

    private boolean enqueueLocked(PartitionedTask task) {
        Partition p = partitionLocked(task.partitionKey());
        if (totalQueued >= depth || p.queue.size() >= depth) {
            return false;
        }
        p.queue.addLast(task);
        totalQueued++;
        available.signalAll();
        return true;
    }

    private Partition partitionLocked(String key) {
        return partitions.computeIfAbsent(key, k -> new Partition(k, initialAllotment));
    }

    private static PartitionedTask asTask(Runnable runnable) {
        Objects.requireNonNull(runnable, "task");
        if (runnable instanceof PartitionedTask task) {
            return task;
        }
        // Anything submitted through the plain Executor API: no partition, its own bucket.
        return new PartitionedTask(new com.palmyralabs.taskmesh.api.TaskRef("", "", null), runnable);
    }

    // ------------------------------------------------------------------ worker side

    /** A worker's next task, routed as the class describes; waits while nothing fits. */
    @Override
    public Runnable take() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (true) {
                Runnable task = takeLocked();
                if (task != null) {
                    return task;
                }
                parked++;
                try {
                    available.await();
                } finally {
                    parked--;
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /** {@link #take()} with a deadline; null when it passes with nothing taken. */
    @Override
    public Runnable poll(long timeout, TimeUnit unit) throws InterruptedException {
        long nanos = unit.toNanos(timeout);
        lock.lockInterruptibly();
        try {
            while (true) {
                Runnable task = takeLocked();
                if (task != null) {
                    return task;
                }
                if (nanos <= 0) {
                    return null;
                }
                parked++;
                try {
                    nanos = available.awaitNanos(nanos);
                } finally {
                    parked--;
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private Runnable takeLocked() {
        Partition own = taskmeshPartitionKey.get();
        if (own != null && partitions.get(own.key) != own) {
            own = null;   // a partition of another queue instance: ignore it
        }
        Partition target = null;
        Partition starved = starvedLocked();
        if (starved != null && starved != own && own != null && own.active >= 1 && donorLocked(own)) {
            target = starved;   // donation: own keeps at least one thread
        } else if (own != null && own.hasWork() && own.hasRoom()) {
            target = own;       // stick
        } else {
            target = mostNeededLocked();   // roam (a starved partition has ratio 0 and wins here)
        }
        if (target == null) {
            taskmeshPartitionKey.remove();   // parks with no partition
            return null;
        }
        PartitionedTask task = target.queue.pollFirst();
        totalQueued--;
        target.active++;
        target.taken++;
        if (target.active >= target.allotment) {
            target.saturated = true;
        }
        taskmeshPartitionKey.set(target);
        notFull.signalAll();
        Partition running = target;
        return () -> {
            try {
                task.run();
            } finally {
                finished(running);
            }
        };
    }

    /** A partition with work, room and no thread at all; the one with the most queued if several. */
    private Partition starvedLocked() {
        Partition best = null;
        for (Partition p : partitions.values()) {
            if (p.active == 0 && p.hasWork() && p.hasRoom()
                    && (best == null || p.queue.size() > best.queue.size())) {
                best = p;
            }
        }
        return best;
    }

    /**
     * Whether the worker finishing in {@code own} may donate itself: own runs more threads than the
     * average partition with threads, or none runs more than the average (all equal). The worker
     * counts as still in own — its {@code active} was already lowered when its task finished.
     */
    private boolean donorLocked(Partition own) {
        long sum = 0;
        int n = 0;
        int mine = own.active + 1;
        for (Partition p : partitions.values()) {
            int threads = p == own ? mine : p.active;
            if (threads > 0) {
                sum += threads;
                n++;
            }
        }
        if ((long) mine * n > sum) {
            return true;
        }
        for (Partition p : partitions.values()) {
            int threads = p == own ? mine : p.active;
            if ((long) threads * n > sum) {
                return false;   // another partition is above the average: it donates
            }
        }
        return true;   // all equal: the current one yields
    }

    private Partition mostNeededLocked() {
        Partition best = null;
        for (Partition p : partitions.values()) {
            if (p.hasWork() && p.hasRoom() && (best == null || MOST_NEEDED.compare(p, best) < 0)) {
                best = p;
            }
        }
        return best;
    }

    private void finished(Partition p) {
        lock.lock();
        try {
            p.active--;
            available.signalAll();   // a slot freed: a parked worker may fit now
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ allotments and pool

    /**
     * One measurement cycle: applies the decisions (a partition not in the map holds), ages the
     * live window, and returns the pool size the engine should move to from {@code currentPool}.
     *
     * <ul>
     * <li>a positive step adds that many only if the partition reached its allotment since the last cycle —
     *     a healthy latency measured on fewer threads says nothing about more (no wind-up);</li>
     * <li>a negative step removes that many, never below the minimum allotment;</li>
     * <li>the pool targets {@code min(maxPool, poolCeiling, sum of live allotments)}, see
     *     {@link #nextPoolSize}.</li>
     * </ul>
     */
    int applyCycle(Map<String, Integer> steps, int poolCeiling, int currentPool, int maxPool) {
        lock.lock();
        try {
            int sumLive = 0;
            int liveCount = 0;
            Map<String, Integer> grants = growthGrants(steps, Math.min(maxPool, poolCeiling));
            for (Partition p : partitions.values()) {
                int step = steps.getOrDefault(p.key, 0);
                if (step > 0) {
                    p.allotment = Math.min(maxAllotment, p.allotment + grants.getOrDefault(p.key, 0));
                } else if (step < 0) {
                    p.allotment = Math.max(minAllotment, p.allotment + step);
                }
                p.idleCycles = p.taken != p.takenAtLastCycle || p.active > 0 ? 0 : p.idleCycles + 1;
                p.takenAtLastCycle = p.taken;
                p.saturated = p.active >= p.allotment;
                if (p.live(liveCycles)) {
                    sumLive += p.allotment;
                    liveCount++;
                }
            }
            available.signalAll();   // a grown allotment may let a parked worker in
            int desired = Math.max(1, Math.min(Math.min(maxPool, poolCeiling), sumLive));
            return nextPoolSize(currentPool, desired, liveCount, poolCeiling);
        } finally {
            lock.unlock();
        }
    }

    /** Whether the partition filled its allotment since its last growth (2026-12-05). */
    boolean saturated(String key) {
        lock.lock();
        try {
            Partition p = partitions.get(key);
            return p != null && p.saturated;
        } finally {
            lock.unlock();
        }
    }

    /** Threads the partition could still be granted under {@code cap} and its own maximum (2026-12-05). */
    int growthRoom(String key, int cap) {
        lock.lock();
        try {
            int sumLive = 0;
            for (Partition q : partitions.values()) {
                if (q.live(liveCycles)) {
                    sumLive += q.allotment;
                }
            }
            Partition p = partitions.get(key);
            int own = maxAllotment - (p == null ? initialAllotment : p.allotment);
            return Math.max(0, Math.min(own, cap - sumLive));
        } finally {
            lock.unlock();
        }
    }

    /** Sets the live window in cycles (at least 1). */
    void setLiveCycles(int cycles) {
        this.liveCycles = Math.max(1, cycles);
    }

    /**
     * One partition's step, applied now (2026-12-04: on a pressure block's close), without ageing the
     * others: a cut removes that many (never below the minimum); growth adds only if the partition
     * filled its allotment since the last cycle, and only into the room under {@code cap}. A partition
     * not seen yet starts at the initial allotment. Returns the allotment after the step.
     */
    int stepOne(String key, int step, int cap) {
        lock.lock();
        try {
            Partition p = partitions.computeIfAbsent(key, k -> new Partition(k, initialAllotment));
            if (step < 0) {
                p.allotment = Math.max(minAllotment, p.allotment + step);
            } else if (step > 0 && p.saturated) {
                Map<String, Integer> grants = growthGrants(Map.of(key, step), cap);
                int g = grants.getOrDefault(key, 0);
                if (g > 0) {
                    p.allotment = Math.min(maxAllotment, p.allotment + g);
                    p.saturated = p.active >= p.allotment;   // it must fill the new allotment before the next
                }
            }
            available.signalAll();
            return p.allotment;
        } finally {
            lock.unlock();
        }
    }

    /** A partition's allotment, or the initial one if it has not been seen. */
    int allotment(String key) {
        lock.lock();
        try {
            Partition p = partitions.get(key);
            return p == null ? initialAllotment : p.allotment;
        } finally {
            lock.unlock();
        }
    }

    /** A partition's running tasks. */
    int active(String key) {
        lock.lock();
        try {
            Partition p = partitions.get(key);
            return p == null ? 0 : p.active;
        } finally {
            lock.unlock();
        }
    }

    /** Running tasks over every partition. */
    int activeTotal() {
        lock.lock();
        try {
            int n = 0;
            for (Partition p : partitions.values()) {
                n += p.active;
            }
            return n;
        } finally {
            lock.unlock();
        }
    }

    int minAllotment() {
        return minAllotment;
    }

    /**
     * Growth granted this cycle (2026-12-03): positive steps of saturated partitions, never taking the
     * live allotments past {@code cap} (the pool can hold no more). Allotments above the pool leave
     * every partition below its allotment, so none ever reads as saturated again and workers stay
     * where they are: a partition that started last sat at 6 of 27 threads with work queued (bench,
     * 10 Divisions on 192 threads). When the headroom is short it goes one thread at a time to the
     * smallest allotment among the growers. Caller holds the lock.
     */
    private Map<String, Integer> growthGrants(Map<String, Integer> steps, int cap) {
        int sumLive = 0;
        List<Partition> growers = new ArrayList<>();
        for (Partition p : partitions.values()) {
            if (p.live(liveCycles)) {
                sumLive += p.allotment;
            }
            if (steps.getOrDefault(p.key, 0) > 0 && p.saturated) {
                growers.add(p);
            }
        }
        // Shrinks this cycle free room for growth in the same cycle.
        for (Partition p : partitions.values()) {
            int step = steps.getOrDefault(p.key, 0);
            if (step < 0 && p.live(liveCycles)) {
                sumLive -= p.allotment - Math.max(minAllotment, p.allotment + step);
            }
        }
        Map<String, Integer> grants = new HashMap<>();
        int requested = growers.stream().mapToInt(p -> Math.min(steps.get(p.key), maxAllotment - p.allotment)).sum();
        int headroom = Math.max(0, cap - sumLive);
        if (requested <= headroom) {
            growers.forEach(p -> grants.put(p.key, steps.get(p.key)));
            return grants;
        }
        for (int left = headroom; left > 0; left--) {
            Partition pick = null;
            for (Partition p : growers) {
                int g = grants.getOrDefault(p.key, 0);
                if (g < Math.min(steps.get(p.key), maxAllotment - p.allotment)
                        && (pick == null || p.allotment + g < pick.allotment + grants.getOrDefault(pick.key, 0))) {
                    pick = p;
                }
            }
            if (pick == null) {
                break;
            }
            grants.merge(pick.key, 1, Integer::sum);
        }
        return grants;
    }

    /**
     * One step of the pool towards {@code desired}: {@code min(gap, ceil((gap + live) / 2))} — fast
     * enough to keep up with every live partition growing by one, never past the target. A pool
     * above the target-side ceiling is cut to the target at once.
     */
    static int nextPoolSize(int current, int desired, int liveCount, int poolCeiling) {
        if (current == desired) {
            return current;
        }
        if (current > poolCeiling) {
            return desired;
        }
        int gap = Math.abs(desired - current);
        int step = Math.min(gap, (gap + Math.max(0, liveCount) + 1) / 2);
        step = Math.max(1, step);
        return desired > current ? current + step : current - step;
    }

    // ------------------------------------------------------------------ views for the poller

    /** Every partition the queue has seen, in first-seen order. */
    List<PartitionSnapshot> snapshot() {
        lock.lock();
        try {
            List<PartitionSnapshot> out = new ArrayList<>(partitions.size());
            partitions.values().forEach(p -> out.add(p.snapshot(liveCycles)));
            return out;
        } finally {
            lock.unlock();
        }
    }

    int initialAllotment() {
        return initialAllotment;
    }

    int depth() {
        return depth;
    }

    /** Workers waiting with nothing to take. */
    int parkedCount() {
        lock.lock();
        try {
            return parked;
        } finally {
            lock.unlock();
        }
    }

    /** Whether more than half the total depth is queued — {@code enqueue()}'s fast-path gate. */
    boolean isHalfFull() {
        lock.lock();
        try {
            return totalQueued > (depth >> 1);
        } finally {
            lock.unlock();
        }
    }

    /** Removes every queued task (shutdown): the rows stay queued in the store, nothing is lost. */
    List<PartitionedTask> clearQueued() {
        List<PartitionedTask> out = new ArrayList<>();
        lock.lock();
        try {
            for (Partition p : partitions.values()) {
                out.addAll(p.queue);
                p.queue.clear();
            }
            totalQueued = 0;
            notFull.signalAll();
            return out;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Removes the queued tasks {@code which} selects (a held partition's, 2026-12-04). They were never
     * claimed, so their rows stay as they are in the store, nothing charged.
     */
    List<PartitionedTask> removeQueuedIf(java.util.function.Predicate<TaskRef> which) {
        List<PartitionedTask> out = new ArrayList<>();
        lock.lock();
        try {
            for (Partition p : partitions.values()) {
                p.queue.removeIf(task -> {
                    if (which.test(task.taskRef())) {
                        out.add(task);
                        return true;
                    }
                    return false;
                });
            }
            if (!out.isEmpty()) {
                totalQueued -= out.size();
                notFull.signalAll();
            }
            return out;
        } finally {
            lock.unlock();
        }
    }

    // ------------------------------------------------------------------ the rest of BlockingQueue

    /** Removes the oldest task of the first partition with work, without running it (draining only). */
    @Override
    public Runnable poll() {
        lock.lock();
        try {
            for (Partition p : partitions.values()) {
                PartitionedTask task = p.queue.pollFirst();
                if (task != null) {
                    totalQueued--;
                    notFull.signalAll();
                    return task;
                }
            }
            return null;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Runnable peek() {
        lock.lock();
        try {
            for (Partition p : partitions.values()) {
                PartitionedTask task = p.queue.peekFirst();
                if (task != null) {
                    return task;
                }
            }
            return null;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean remove(Object o) {
        if (!(o instanceof PartitionedTask task)) {
            return false;
        }
        lock.lock();
        try {
            Partition p = partitions.get(task.partitionKey());
            if (p != null && p.queue.remove(task)) {
                totalQueued--;
                notFull.signalAll();
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public int size() {
        lock.lock();
        try {
            return totalQueued;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public int remainingCapacity() {
        lock.lock();
        try {
            return depth - totalQueued;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public int drainTo(Collection<? super Runnable> c) {
        return drainTo(c, Integer.MAX_VALUE);
    }

    @Override
    public int drainTo(Collection<? super Runnable> c, int maxElements) {
        lock.lock();
        try {
            int n = 0;
            for (Partition p : partitions.values()) {
                while (n < maxElements && !p.queue.isEmpty()) {
                    c.add(p.queue.pollFirst());
                    totalQueued--;
                    n++;
                }
            }
            notFull.signalAll();
            return n;
        } finally {
            lock.unlock();
        }
    }

    /** A snapshot: removal through it is not supported (use {@link #remove(Object)}). */
    @Override
    public Iterator<Runnable> iterator() {
        lock.lock();
        try {
            List<Runnable> all = new ArrayList<>(totalQueued);
            partitions.values().forEach(p -> all.addAll(p.queue));
            return java.util.Collections.unmodifiableList(all).iterator();
        } finally {
            lock.unlock();
        }
    }
}

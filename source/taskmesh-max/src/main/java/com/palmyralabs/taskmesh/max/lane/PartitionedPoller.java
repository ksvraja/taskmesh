package com.palmyralabs.taskmesh.max.lane;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import com.palmyralabs.taskmesh.api.TaskRef;

import lombok.extern.slf4j.Slf4j;

/**
 * Fills the partitioned queue (2026-12-03). Each cycle:
 *
 * <ol>
 * <li><b>Rates</b>: each partition's drain per thread, from the tasks taken since the last cycle,
 *     smoothed. Sampled only while the partition had threads on it, so an empty or starved
 *     partition does not read as slow. Unmeasured: one task per {@code coldTaskSeconds}.</li>
 * <li><b>Want</b>: what each partition should hold — {@code rate x allotment x horizon} — minus what
 *     it holds. If together they want more than the queue's free room less the discovery reserve,
 *     every want is scaled down in proportion, so the room is shared by drain, never taken
 *     oldest-first by one partition. The reserve (the cold want, at most a quarter of the queue)
 *     is left to the shared query, so a new partition is found while known ones are busy.</li>
 * <li><b>Dedicated queries</b>: the {@value #DEDICATED_QUERIES} emptiest partitions that want rows
 *     (fewest seconds of work queued, then the largest want) get a query of their own. Each asks for {@code held + want} rows, because the oldest rows it returns are the
 *     ones this node already holds (queued or running) — asking for {@code want} alone would return
 *     only those. A partition whose query comes back short has nothing more: it is left to the
 *     shared query for {@value #EXHAUSTED_SECONDS} s.</li>
 * <li><b>Shared queries for the rest</b>, oldest first, up to the room left. They exclude the
 *     dedicated partitions and every known partition that wants nothing, and take at most
 *     {@code held + want} rows per partition ({@code cold want} for one not seen before), dropping
 *     the rest in Java: oldest-first, one partition's backlog would otherwise fill the room and hide
 *     every partition behind it (seen on the bench, 2026-12-03). A partition seen in a query is
 *     excluded from the next; the query budget left after the dedicated queries
 *     ({@value #QUERIES_PER_POLL} in all) is spent this way. If the last query still cut a partition
 *     off, more may be hiding: the next poll comes at the shortest delay.</li>
 * <li><b>Next delay</b>: when the first partition would be half drained, within the poll bounds.</li>
 * </ol>
 * Not thread-safe: the engine's single poller thread calls it.
 */
@Slf4j
final class PartitionedPoller {

    /** Partitions polled with a query of their own per cycle; the others share one query. */
    static final int DEDICATED_QUERIES = 4;
    /** Queries per poll in all: the dedicated ones plus the shared ones. */
    static final int QUERIES_PER_POLL = DEDICATED_QUERIES + 1;
    /** A partition whose dedicated query came back short is left to the shared query this long. */
    static final long EXHAUSTED_SECONDS = 5;
    /** Shorter intervals give no usable rate sample. */
    static final double MIN_SAMPLE_SECONDS = 0.2;
    /** Weight of the newest rate sample. */
    static final double RATE_SMOOTHING = 0.3;
    /** Lowest drain assumed per thread, tasks/s, so a want never collapses to nothing. */
    static final double MIN_RATE_PER_THREAD = 0.01;
    /** Re-poll when the first partition has drained this fraction of what it holds. */
    static final double DRAIN_FRACTION = 0.5;

    /** Where claimable rows come from: the ledger, or a fake in tests. */
    interface ClaimableSource {
        List<TaskRef> inPartition(Instant now, String partitionKey, int limit);

        List<TaskRef> excluding(Instant now, Collection<String> partitionKeys, int limit);

        /** Whether a task's partition is held right now: such tasks leave the queue (2026-12-04). */
        default boolean isHeld(TaskRef taskRef) {
            return false;
        }
    }

    /** One partition's drain measurement. */
    private static final class Rate {
        double perThread = -1;
        long lastTaken;
        int lastActive;
        long exhaustedUntilNanos;
        boolean seen;
    }

    private final PartitionedExecutionQueue queue;
    private final ClaimableSource source;
    private final double coldTaskSeconds;
    private final double horizonSeconds;
    private final long pollMinMillis;
    private final long pollMaxMillis;
    private final String nodeId;
    private final Map<String, Rate> rates = new HashMap<>();
    private long lastNanos = -1;

    PartitionedPoller(PartitionedExecutionQueue queue, ClaimableSource source, double coldTaskSeconds,
                      double horizonSeconds, long pollMinMillis, long pollMaxMillis, String nodeId) {
        this.queue = queue;
        this.source = source;
        this.coldTaskSeconds = Math.max(0.001, coldTaskSeconds);
        this.horizonSeconds = Math.max(1, horizonSeconds);
        this.pollMinMillis = Math.max(1, pollMinMillis);
        this.pollMaxMillis = Math.max(this.pollMinMillis, pollMaxMillis);
        this.nodeId = nodeId;
    }

    /**
     * One cycle. {@code submit} queues a row (dedup and type filter included) and says whether it
     * did. Returns the delay before the next cycle, in milliseconds.
     */
    long poll(Instant now, long nanoTime, Predicate<TaskRef> submit) {
        List<PartitionSnapshot> parts = queue.snapshot();
        sampleRates(parts, nanoTime);

        int queuedTotal = parts.stream().mapToInt(PartitionSnapshot::queued).sum();
        int globalRoom = queue.depth() - queuedTotal;
        if (globalRoom <= 0) {
            return nextDelay(0);
        }

        // Known partitions never fill the whole room: the last discoveryReserve() rows are left to
        // the shared query, the only one that finds a partition this node has not seen yet. Without
        // it, busy partitions wanting more than the room took it all through their dedicated queries
        // and a new partition waited until they wound down (bench, 2026-12-03: 120 s).
        int knownRoom = Math.max(0, globalRoom - discoveryReserve());
        Map<String, Integer> want = wants(parts, knownRoom);
        Map<String, PartitionSnapshot> byKey = new HashMap<>();
        parts.forEach(p -> byKey.put(p.partitionKey(), p));

        // Emptiest first: the fewest seconds of work queued, then the largest want. Ranked by want
        // alone, the big partitions always took the four queries and a smaller one, left to the
        // shared query behind their older rows, sat empty for 75 s (bench, 10 Divisions, 2026-12-03).
        List<String> dedicated = new ArrayList<>();
        want.entrySet().stream()
                .filter(e -> e.getValue() > 0 && rate(e.getKey()).exhaustedUntilNanos - nanoTime <= 0)
                .sorted(Comparator.<Map.Entry<String, Integer>>comparingDouble(e -> queuedSeconds(byKey.get(e.getKey())))
                        .thenComparing(Map.Entry.<String, Integer>comparingByValue(Comparator.reverseOrder())))
                .limit(DEDICATED_QUERIES)
                .forEach(e -> dedicated.add(e.getKey()));

        int accepted = 0;
        int queries = 0;
        Map<String, Integer> received = new HashMap<>();
        for (String key : dedicated) {
            if (accepted >= knownRoom) {
                break;
            }
            PartitionSnapshot p = byKey.get(key);
            int held = p.queued() + p.active();
            int limit = held + Math.min(want.get(key), knownRoom - accepted);
            List<TaskRef> rows = source.inPartition(now, key, limit);
            queries++;
            int got = submitAll(rows, submit, received);
            accepted += got;
            if (rows.size() < limit) {
                rate(key).exhaustedUntilNanos = nanoTime + TimeUnit.SECONDS.toNanos(EXHAUSTED_SECONDS);
            }
        }

        boolean hidden = false;
        Set<String> excluded = new HashSet<>(dedicated);
        for (PartitionSnapshot p : parts) {
            String k = p.partitionKey();
            if (want.getOrDefault(k, 0) == 0 && rate(k).exhaustedUntilNanos - nanoTime <= 0) {
                excluded.add(k);   // known and wanting nothing
            }
        }
        Map<String, Integer> seen = new HashMap<>();
        while (accepted < globalRoom && queries < QUERIES_PER_POLL) {
            int room = globalRoom - accepted;
            int heldIncluded = parts.stream().filter(p -> !excluded.contains(p.partitionKey()))
                    .mapToInt(p -> p.queued() + p.active()).sum();
            int limit = room + heldIncluded;
            List<TaskRef> rows = source.excluding(now, excluded, limit);
            queries++;
            Set<String> cut = new HashSet<>();
            List<TaskRef> keep = new ArrayList<>();
            for (TaskRef row : rows) {
                String k = key(row);
                if (seen.merge(k, 1, Integer::sum) > shareCap(k, byKey, want)) {
                    cut.add(k);
                    continue;
                }
                keep.add(row);
                Rate r = rates.get(k);
                if (r != null) {
                    r.exhaustedUntilNanos = nanoTime;   // it has rows again: back to dedicated queries
                }
            }
            accepted += submitAll(keep, submit, received);
            hidden = !cut.isEmpty() && rows.size() >= limit;
            if (!hidden) {
                break;   // the query reached every row it could
            }
            rows.forEach(r -> excluded.add(key(r)));
        }

        long delay = hidden ? pollMinMillis : nextDelay(accepted);
        if (log.isDebugEnabled()) {
            log.debug("partitioned poll on {}: room {}, want {}, dedicated {}, received {}, queries {}{}, next in {} ms",
                    nodeId, globalRoom, want, dedicated, received, queries, hidden ? ", more hidden" : "", delay);
        }
        return delay;
    }

    /** Most rows a shared query may hand one partition: held + want, or the cold want if not seen before. */
    private int shareCap(String key, Map<String, PartitionSnapshot> byKey, Map<String, Integer> want) {
        PartitionSnapshot p = byKey.get(key);
        if (p == null) {
            return coldWant();
        }
        return p.queued() + p.active() + Math.max(want.getOrDefault(key, 0), 0);
    }

    /** Seconds of work a partition has queued at its allotment's drain. */
    private double queuedSeconds(PartitionSnapshot p) {
        return p.queued() / (perThreadRate(p.partitionKey()) * Math.max(1, p.allotment()));
    }

    /** Room kept for the shared query: the cold want, at most a quarter of the queue. */
    int discoveryReserve() {
        return Math.min(coldWant(), queue.depth() / 4);
    }

    /** What a partition never seen before is given: the cold rate at the initial allotment, over the horizon. */
    int coldWant() {
        return (int) Math.max(1, Math.ceil(queue.initialAllotment() * horizonSeconds / coldTaskSeconds));
    }

    private int submitAll(List<TaskRef> rows, Predicate<TaskRef> submit, Map<String, Integer> received) {
        int got = 0;
        for (TaskRef row : rows) {
            if (submit.test(row)) {
                got++;
                received.merge(key(row), 1, Integer::sum);
            }
        }
        return got;
    }

    private static String key(TaskRef row) {
        return row.partitionKey() == null ? PartitionedTask.NO_PARTITION : row.partitionKey();
    }

    private Rate rate(String key) {
        return rates.computeIfAbsent(key, k -> new Rate());
    }

    /** Folds the tasks taken since the last cycle into each partition's rate per thread. */
    private void sampleRates(List<PartitionSnapshot> parts, long nanoTime) {
        double elapsed = lastNanos < 0 ? 0 : (nanoTime - lastNanos) / 1_000_000_000.0;
        boolean sample = elapsed >= MIN_SAMPLE_SECONDS;
        for (PartitionSnapshot p : parts) {
            Rate r = rate(p.partitionKey());
            if (!r.seen) {
                r.seen = true;
                r.lastTaken = p.taken();
                r.lastActive = p.active();
                continue;
            }
            if (!sample) {
                continue;
            }
            double threads = (r.lastActive + p.active()) / 2.0;
            if (threads > 0) {
                double observed = (p.taken() - r.lastTaken) / elapsed / Math.max(1.0, threads);
                r.perThread = r.perThread < 0 ? observed
                        : (1 - RATE_SMOOTHING) * r.perThread + RATE_SMOOTHING * observed;
            }
            r.lastTaken = p.taken();
            r.lastActive = p.active();
        }
        if (lastNanos < 0 || sample) {
            lastNanos = nanoTime;
        }
    }

    /** Tasks per second one thread of this partition drains; the cold estimate until measured. */
    double perThreadRate(String key) {
        Rate r = rates.get(key);
        double measured = r == null ? -1 : r.perThread;
        return measured < 0 ? 1.0 / coldTaskSeconds : Math.max(MIN_RATE_PER_THREAD, measured);
    }

    /** Each partition's want, scaled to fit {@code globalRoom}. */
    Map<String, Integer> wants(List<PartitionSnapshot> parts, int globalRoom) {
        Map<String, Integer> want = new HashMap<>();
        long total = 0;
        for (PartitionSnapshot p : parts) {
            double target = perThreadRate(p.partitionKey()) * p.allotment() * horizonSeconds;
            int w = (int) Math.max(0, Math.min(queue.depth() - p.queued(), Math.ceil(target) - p.queued()));
            want.put(p.partitionKey(), w);
            total += w;
        }
        if (total > globalRoom) {
            double scale = (double) globalRoom / total;
            for (PartitionSnapshot p : parts) {
                int w = want.get(p.partitionKey());
                if (w > 0) {
                    int scaled = (int) Math.ceil(w * scale);
                    want.put(p.partitionKey(), p.queued() == 0 ? Math.max(1, scaled) : scaled);
                }
            }
        }
        return want;
    }

    /** When the first partition would be {@value #DRAIN_FRACTION} drained; bounds when nothing is queued. */
    private long nextDelay(int acceptedThisCycle) {
        double soonest = Double.MAX_VALUE;
        for (PartitionSnapshot p : queue.snapshot()) {
            if (p.queued() == 0) {
                continue;
            }
            double drain = perThreadRate(p.partitionKey()) * Math.max(1, p.active());
            soonest = Math.min(soonest, p.queued() / drain * DRAIN_FRACTION);
        }
        long millis;
        if (soonest == Double.MAX_VALUE) {
            millis = acceptedThisCycle > 0 ? pollMinMillis : pollMaxMillis;
        } else {
            millis = (long) (soonest * 1000);
        }
        return Math.max(pollMinMillis, Math.min(pollMaxMillis, millis));
    }
}

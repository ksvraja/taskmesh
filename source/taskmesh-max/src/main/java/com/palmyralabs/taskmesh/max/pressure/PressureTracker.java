package com.palmyralabs.taskmesh.max.pressure;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

import com.palmyralabs.taskmesh.api.PressureKind;

/**
 * One channel's readings for one partition (or the node), in blocks (2026-12-04, ported from the
 * toolkit's per-Division block tracker). A block closes on the tick once it is {@code blockSeconds} old with at
 * least {@code minBlockReadings} (2026-12-05: by time only, whatever the rate); a closed block is acted on at once.
 * Each reading is rolled up as it arrives (count, sum, failures, errors, size sums); only the block's
 * {@code slowestKept} slowest readings are held, in a min-heap, for the trim, the tail and p95: exact while the
 * slowest 5% of a block fit in it. The smoothed value is recomputed from the blocks still valid, oldest first, each
 * block's mean capped. Not thread-safe: the engine locks around it.
 */
final class PressureTracker {

    /**
     * A closed block. {@code mean} is the body: the mean without the slowest max(1, n/100) readings (none below
     * {@link #TRIM_FROM} readings; failures are never dropped). {@code tail} is the slowest reading kept out, about
     * the block's p99 (NaN when none was dropped); {@code rawMean} is the mean of every reading (2026-12-05).
     * {@code kb}: mean KB of the successful readings that carried a size; {@code msPerKb}: the slope of latency on
     * size, pooled within blocks over the kept blocks and this one (NaN below {@link #NORM_FROM} sized readings or with
     * no size spread). {@code sizeAdj}: ms taken off the body for this block's size mix (0 unless size normalisation is
     * on): {@code max(0, msPerKb) x (kb - the kept blocks' mean KB)} (2026-12-05). {@code sized}, {@code sumKb},
     * {@code sxx}, {@code sxy}: the block's own size sums, pooled by later blocks.
     */
    record Block(long closedNanos, int readings, double mean, int failures, int errors, long sequence, double tail,
            double rawMean, double p95, double kb, double msPerKb, double sizeAdj, int sized, double sumKb, double sxx,
            double sxy) {
        double failureShare() {
            return readings == 0 ? 0 : (double) failures / readings;
        }
    }

    private final int slowestKept;
    private final int blocksKept;
    private final double alpha;
    private final boolean sizeNorm;

    /** Fewest readings in a block before its slowest are kept out of the body. */
    static final int TRIM_FROM = 20;
    /** Fewest sized readings, over the kept blocks, before the latency-on-size slope is used. */
    static final int NORM_FROM = 200;

    private final ArrayDeque<Block> blocks = new ArrayDeque<>();
    private final int[] slowest;    // min-heap of the block's slowest readings: allocation-free per reading
    private int slowestCount;
    private int openValueCount;     // readings that are not failures (the base for p95)
    private long openSince;
    private int openCount;
    private long openSum;
    private int openFailures;
    private int openErrors;
    private int sized;          // successful readings with a size: sums for the block's mean size and latency-on-size slope
    private double sumKb;
    private double sumKbKb;
    private double sumMs;
    private double sumMsKb;
    private long lastReadingNanos;
    private long closedCount;
    private long totalReadings;

    PressureTracker(int slowestKept, int blocksKept, double alpha) {
        this(slowestKept, blocksKept, alpha, false);
    }

    /** {@code sizeNorm}: take each block's size mix out of its body (2026-12-05). */
    PressureTracker(int slowestKept, int blocksKept, double alpha, boolean sizeNorm) {
        this.sizeNorm = sizeNorm;
        this.slowestKept = Math.max(1, slowestKept);
        this.slowest = new int[this.slowestKept];
        this.blocksKept = Math.max(2, blocksKept);
        this.alpha = Math.min(1, Math.max(0.01, alpha));
    }

    /** Adds a reading; blocks close on the tick only, so this returns null. */
    Block record(PressureKind kind, int value, int failureFloor, long now) {
        return record(kind, value, -1, failureFloor, now);
    }

    /** Adds a reading with the bytes it moved (negative: unknown); blocks close on the tick only, so null. */
    Block record(PressureKind kind, int value, long bytes, int failureFloor, long now) {
        int v = Math.max(0, value);
        if (kind == PressureKind.FAILURE) {
            v = Math.max(v, failureFloor);
            openFailures++;
        } else {
            if (kind == PressureKind.ERROR) {
                openErrors++;
            }
            openValueCount++;
            keepIfSlow(v);
            if (bytes >= 0 && kind == PressureKind.FEEDBACK) {
                double kb = bytes / 1024.0;
                sized++;
                sumKb += kb;
                sumKbKb += kb * kb;
                sumMs += v;
                sumMsKb += v * kb;
            }
        }
        if (openCount == 0) {
            openSince = now;
        }
        openCount++;
        openSum += v;
        totalReadings++;
        lastReadingNanos = now;
        return null;
    }

    /** Closes the open block if it is old enough and has enough readings (the tick's rule). */
    Block closeIfAged(long now, long maxAgeNanos, int minReadings) {
        if (openCount >= Math.max(1, minReadings) && now - openSince >= maxAgeNanos) {
            return close(now);
        }
        return null;
    }

    private Block close(long now) {
        int drop = openCount >= TRIM_FROM ? Math.min(openValueCount, Math.max(1, openCount / 100)) : 0;
        double body = (double) openSum / openCount;
        double tail = Double.NaN;
        double p95 = Double.NaN;
        if (drop > 0) {
            // the heap holds the slowest readings: sorted ascending, the last ones are the slowest of the block
            int[] v = java.util.Arrays.copyOf(slowest, slowestCount);
            java.util.Arrays.sort(v);
            int above = openValueCount - 1 - (int) Math.floor(0.95 * (openValueCount - 1));   // readings above p95
            p95 = above < v.length ? v[v.length - 1 - above] : v[0];
            drop = Math.min(drop, v.length);
            long dropped = 0;
            for (int i = v.length - drop; i < v.length; i++) {
                dropped += v[i];
            }
            tail = v[v.length - drop];
            body = (double) (openSum - dropped) / (openCount - drop);
        }
        double kb = sized == 0 ? Double.NaN : sumKb / sized;
        double sxx = sized == 0 ? 0 : sumKbKb - sumKb * sumKb / sized;
        double sxy = sized == 0 ? 0 : sumMsKb - sumKb * sumMs / sized;
        // pooled within blocks: load differs between blocks, so only each block's own size spread counts
        int n = sized;
        double kbSum = sumKb;
        double pxx = sxx;
        double pxy = sxy;
        for (Block k : blocks) {
            n += k.sized();
            kbSum += k.sumKb();
            pxx += k.sxx();
            pxy += k.sxy();
        }
        double msPerKb = n >= NORM_FROM && pxx > 1e-9 ? pxy / pxx : Double.NaN;
        double sizeAdj = 0;
        if (sizeNorm && !Double.isNaN(msPerKb) && !Double.isNaN(kb)) {
            sizeAdj = Math.max(0, msPerKb) * (kb - kbSum / n);
            body = Math.max(0, body - sizeAdj);
        }
        Block b = new Block(now, openCount, body, openFailures, openErrors, ++closedCount, tail,
                (double) openSum / openCount, p95, kb, msPerKb, sizeAdj, sized, sumKb, sxx, sxy);
        clearSized();
        openValueCount = 0;
        slowestCount = 0;
        blocks.addLast(b);
        while (blocks.size() > blocksKept) {
            blocks.removeFirst();
        }
        openCount = 0;
        openSum = 0;
        openFailures = 0;
        openErrors = 0;
        return b;
    }

    /** Blocks closed within {@code validNanos} of {@code now}, oldest first. */
    List<Block> validBlocks(long now, long validNanos) {
        List<Block> out = new ArrayList<>(blocks.size());
        for (Block b : blocks) {
            if (validNanos <= 0 || now - b.closedNanos() <= validNanos) {
                out.add(b);
            }
        }
        return out;
    }

    /** The smoothed value over the valid blocks (each mean capped at {@code cap}); NaN if none. */
    double smoothed(long now, long validNanos, double cap) {
        double s = Double.NaN;
        for (Block b : validBlocks(now, validNanos)) {
            double m = cap > 0 ? Math.min(b.mean(), cap) : b.mean();
            s = Double.isNaN(s) ? m : alpha * m + (1 - alpha) * s;
        }
        return s;
    }

    Block latestBlock() {
        return blocks.peekLast();
    }

    long lastReadingNanos() {
        return lastReadingNanos;
    }

    long closedCount() {
        return closedCount;
    }

    long totalReadings() {
        return totalReadings;
    }

    int openReadings() {
        return openCount;
    }

    /** Back to never measured. */
    void forget() {
        blocks.clear();
        openValueCount = 0;
        slowestCount = 0;
        openCount = 0;
        openSum = 0;
        openFailures = 0;
        openErrors = 0;
        clearSized();
        lastReadingNanos = 0;
    }

    /** Keeps {@code v} if it is among the block's {@code slowestKept} slowest so far. */
    private void keepIfSlow(int v) {
        if (slowestCount < slowestKept) {
            int i = slowestCount++;
            while (i > 0 && slowest[(i - 1) / 2] > v) {
                slowest[i] = slowest[(i - 1) / 2];
                i = (i - 1) / 2;
            }
            slowest[i] = v;
        } else if (v > slowest[0]) {
            int i = 0;
            while (true) {
                int c = 2 * i + 1;
                if (c >= slowestCount) {
                    break;
                }
                if (c + 1 < slowestCount && slowest[c + 1] < slowest[c]) {
                    c++;
                }
                if (slowest[c] >= v) {
                    break;
                }
                slowest[i] = slowest[c];
                i = c;
            }
            slowest[i] = v;
        }
    }

    private void clearSized() {
        sized = 0;
        sumKb = 0;
        sumKbKb = 0;
        sumMs = 0;
        sumMsKb = 0;
    }
}

package com.palmyralabs.taskmesh.max.pressure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;

import com.palmyralabs.taskmesh.api.PressureKind;

/** Time-only blocks with an online rollup and the 256 slowest readings kept (2026-12-05). */
class PressureTrackerTest {

    private static final long S = 1_000_000_000L;

    @Test
    void theSlowestHeapGivesTheSameBodyTailAndP95AsSortingEveryReading() {
        Random rnd = new Random(42);
        for (int n : new int[] {20, 100, 256, 625, 2000, 5120}) {
            PressureTracker t = new PressureTracker(256, 24, 0.3);
            int[] all = new int[n];
            long sum = 0;
            for (int i = 0; i < n; i++) {
                all[i] = 100 + rnd.nextInt(400) + (rnd.nextInt(50) == 0 ? rnd.nextInt(3000) : 0);
                sum += all[i];
                assertNull(t.record(PressureKind.FEEDBACK, all[i], 0, i), "a block never closes on a reading");
            }
            PressureTracker.Block b = t.closeIfAged(5 * S, 5 * S, 8);
            Arrays.sort(all);
            int drop = Math.max(1, n / 100);
            long dropped = 0;
            for (int i = n - drop; i < n; i++) {
                dropped += all[i];
            }
            assertEquals((double) (sum - dropped) / (n - drop), b.mean(), 1e-9, "body at " + n);
            assertEquals(all[n - drop], b.tail(), 1e-9, "tail at " + n);
            assertEquals(all[(int) Math.floor(0.95 * (n - 1))], b.p95(), 1e-9, "p95 at " + n);
            assertEquals(n, b.readings());
        }
    }

    @Test
    void aBlockClosesOnlyByTimeWithEnoughReadings() {
        PressureTracker t = new PressureTracker(256, 24, 0.3);
        for (int i = 0; i < 1000; i++) {
            assertNull(t.record(PressureKind.FEEDBACK, 300, 0, 0));
        }
        assertNull(t.closeIfAged(4 * S, 5 * S, 8), "not yet 5 s");
        assertEquals(1000, t.closeIfAged(5 * S, 5 * S, 8).readings());
        for (int i = 0; i < 7; i++) {
            t.record(PressureKind.FEEDBACK, 300, 0, 6 * S);
        }
        assertNull(t.closeIfAged(20 * S, 5 * S, 8), "fewer than 8 readings: waits");
    }
}

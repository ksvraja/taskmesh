package com.palmyralabs.taskmesh.max.pressure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import com.palmyralabs.taskmesh.api.PressureBand;
import com.palmyralabs.taskmesh.max.pressure.UsageModeDetector.Mode;

/** The tuned curved model (2026-12-05): two stages, the older-blocks curve, growth by usage mode. */
class CurvedPressureModelTest {

    private static final PressureBand BAND = new PressureBand(250, 450);   // R 250, T 350, D 450

    private long block;

    private int step(CurvedPressureModel m, double latency, int n, Mode mode) {
        return m.step("905", new PressureView(latency, latency, BAND, false, ++block, Double.NaN, true, 1000,
                mode), n);
    }

    /** Blocks at {@code latency} until the model grows; the block it grew on (0: none within 30). */
    private int blocksToGrow(CurvedPressureModel m, double latency, int n, Mode mode) {
        for (int i = 1; i <= 30; i++) {
            if (step(m, latency, n, mode) > 0) {
                return i;
            }
        }
        return 0;
    }

    @Test
    void theDefaultIsTheTunedSpec() {
        CurvedPressureModel.Settings s = CurvedPressureModel.defaults().settings();
        assertEquals(3, s.growBlocks(), "stage 1: 3 blocks of history");
        assertEquals(0.25, s.oldMin());
        assertEquals(0.5, s.umGrow()[0]);
        assertEquals(1.0, s.umGrow()[1]);
    }

    @Test
    void belowRGrowthWaitsThreeBlocksAndFromRNine() {
        assertTrue(blocksToGrow(CurvedPressureModel.defaults(), 150, 20, Mode.NORMAL) <= 4, "stage 1: about 3 blocks");
        int s2 = blocksToGrow(CurvedPressureModel.defaults(), 300, 20, Mode.NORMAL);
        assertTrue(s2 >= 9, "stage 2: at least 9 blocks: " + s2);
    }

    @Test
    void anOverrideIsLaidOverTheTunedSpec() {
        int s2 = blocksToGrow(CurvedPressureModel.tuned("s2.growN=6"), 300, 20, Mode.NORMAL);
        assertTrue(s2 >= 6 && s2 < 9, "stage 2 with growN=6: " + s2);
        assertEquals(3, CurvedPressureModel.tuned("").settings().growBlocks());
    }

    @Test
    void fromRCourtesyGrowsByHalfSteps() {
        CurvedPressureModel normal = CurvedPressureModel.defaults();
        CurvedPressureModel courtesy = CurvedPressureModel.defaults();
        int gN = 0;
        int gC = 0;
        for (int i = 0; i < 30 && (gN == 0 || gC == 0); i++) {
            int a = step(normal, 280, 40, Mode.NORMAL);
            int b = step(courtesy, 280, 40, Mode.COURTESY);
            gN = gN == 0 ? Math.max(0, a) : gN;
            gC = gC == 0 ? Math.max(0, b) : gC;
        }
        assertTrue(gN > 0 && gC > 0, "both grow: " + gN + ", " + gC);
        assertTrue(gC < gN, "COURTESY steps are smaller: " + gC + " < " + gN);
    }

    @Test
    void aBlockAboveDCuts() {
        assertTrue(step(CurvedPressureModel.defaults(), 600, 20, Mode.NORMAL) < 0);
    }

    /** Growth stops at the hold band's top by Little's law: at 330 ms one thread adds 330 / 40, so 40 may grow by 4. */
    @Test
    void growthNeverStepsOverTheBandTop() {
        CurvedPressureModel m = CurvedPressureModel.defaults();
        int g = 0;
        for (int i = 0; i < 30 && g == 0; i++) {
            g = step(m, 330, 40, Mode.NORMAL);
        }
        assertTrue(g > 0 && g <= 4, "grew by " + g);
        assertTrue(step(CurvedPressureModel.defaults(), 150, 20, Mode.NORMAL) >= 0);
    }

    /** The two-node run of 2026-12-05: at about 460 ms, 35 lost 12 but 6 lost 3 under ceil; rounded it loses 2. */
    @Test
    void aboveDCutsAreRoundedNotCeiled() {
        assertEquals(-12, step(CurvedPressureModel.defaults(), 462, 35, Mode.NORMAL));
        assertEquals(-2, step(CurvedPressureModel.defaults(), 462, 6, Mode.NORMAL));
        assertEquals(-1, step(CurvedPressureModel.defaults(), 452, 2, Mode.NORMAL), "always at least one thread");
    }
}

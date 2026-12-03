package com.palmyralabs.taskmesh.max.lane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** The smoothed policy at fraction 0.7 with the perfmock thresholds: R 110 ms, D 200 ms, so T = 173 ms. */
class SmoothedStepPolicyTest {

    private final TargetStepPolicy base = new TargetStepPolicy(0.7, 0.05, AllotmentGrowth.gap(10),
            AllotmentReduction.ratio());
    private final SmoothedStepPolicy policy = new SmoothedStepPolicy(base, 0.3);

    private static PartitionSignal signal(long growthMs, long reductionMs) {
        return new PartitionSignal(growthMs * 1000, reductionMs * 1000, 110_000, 200_000);
    }

    @Test
    void aSmallPartitionNearTheTargetHoldsWhereTheBasePolicyHunts() {
        int baseMoves = 0;
        for (int i = 0; i < 20; i++) {
            PartitionSignal s = i % 2 == 0 ? signal(160, 170) : signal(180, 185);   // 12 threads around T
            baseMoves += base.step(s, 12) != 0 ? 1 : 0;
            assertEquals(0, policy.step("903", s, 12), "cycle " + i);
        }
        assertEquals(20, baseMoves, "the base policy grows and cuts every cycle");
    }

    @Test
    void belowRecoverItGrowsAsFastAsTheBasePolicy() {
        PartitionSignal restored = signal(97, 97);
        assertEquals(base.step(restored, 2), policy.step("901", restored, 2));
        assertEquals(4, policy.step("901", restored, 2));
    }

    @Test
    void aboveDegradeItCutsAsFastAsTheBasePolicy() {
        PartitionSignal overloaded = signal(400, 400);
        assertEquals(base.step(overloaded, 24), policy.step("902", overloaded, 24));
    }

    @Test
    void aSustainedExcessInsideTheThresholdsStillComesDown() {
        // Latency follows the allotment (past the knee): 195 ms at 24 threads, so T is met at ~21.
        int allotment = 24;
        for (int i = 0; i < 20; i++) {
            long latency = Math.round(195.0 * allotment / 24);
            allotment += policy.step("904", signal(latency, latency), allotment);
        }
        assertTrue(allotment >= 20 && allotment <= 22, "settles near 24 x 173 / 195 = 21: " + allotment);
    }

    @Test
    void eachPartitionHasItsOwnMemory() {
        policy.step("A", signal(97, 97), 2);
        assertEquals(6.0, policy.desired("A"));
        assertEquals(-1.0, policy.desired("B"));
    }
}

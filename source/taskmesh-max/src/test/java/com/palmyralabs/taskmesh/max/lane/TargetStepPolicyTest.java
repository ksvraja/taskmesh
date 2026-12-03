package com.palmyralabs.taskmesh.max.lane;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/** The target policy at fraction 0.7 with the bench thresholds: R 200 ms, D 320 ms, so T = 284 ms. */
class TargetStepPolicyTest {

    private final TargetStepPolicy policy = new TargetStepPolicy(0.7, 0.05, AllotmentGrowth.gap(10),
            AllotmentReduction.ratio());

    @Test
    void theDefaultTargetIsHalfwayFromRecoverToDegrade() {
        assertEquals(260_000, TargetStepPolicy.defaults().targetMicros(new PartitionSignal(0, 0, 200_000, 320_000)));
    }

    private int step(long growthMs, long reductionMs, int allotment) {
        return policy.step(new PartitionSignal(growthMs * 1000, reductionMs * 1000, 200_000, 320_000), allotment);
    }

    @Test
    void theTargetIsSevenTenthsFromRecoverToDegrade() {
        assertEquals(284_000, policy.targetMicros(new PartitionSignal(0, 0, 200_000, 320_000)));
    }

    @Test
    void growthIsProportionalToTheGapBelowTheTarget() {
        assertEquals(5, step(145, 145, 8));
        assertEquals(3, step(200, 200, 8));
        assertEquals(1, step(250, 250, 30));
    }

    @Test
    void inTheDeadBandItHolds() {
        assertEquals(0, step(275, 275, 24));
        assertEquals(0, step(295, 295, 24));
    }

    @Test
    void reductionScalesTheAllotmentByTargetOverLatency() {
        assertEquals(-2, step(300, 300, 24));
        assertEquals(-3, step(320, 320, 24));
        assertEquals(-12, step(568, 568, 24));
        assertEquals(-19, step(1280, 1280, 24));
        assertEquals(-1, step(300, 300, 2), "at least one; the lane clamps at its floor");
    }

    @Test
    void aGoodLastBlockOnABadAverageIsNotGrown() {
        assertEquals(-3, step(150, 320, 24));
    }
}

package com.palmyralabs.taskmesh.max.lane;

/**
 * Steers each partition towards a target latency between its thresholds (2026-12-03):
 * {@code T = R + (D − R) × targetFraction}. Within {@code ±deadBand × T} it holds; above it
 * {@link AllotmentReduction} decides (judged on the reduction latency); below it
 * {@link AllotmentGrowth} decides (judged on the growth latency). Reduction is checked first: a
 * partition that is both (a good last block on a bad average) is not grown.
 */
public final class TargetStepPolicy implements AllotmentStepPolicy {

    private final double targetFraction;
    private final double deadBand;
    private final AllotmentGrowth growth;
    private final AllotmentReduction reduction;

    public TargetStepPolicy(double targetFraction, double deadBand, AllotmentGrowth growth,
            AllotmentReduction reduction) {
        this.targetFraction = targetFraction;
        this.deadBand = Math.max(0, deadBand);
        this.growth = growth;
        this.reduction = reduction;
    }

    /**
     * Defaults: target halfway from R to D (0.5; was 0.7 until 2026-12-03, which on the bench held
     * busy Divisions ~50% past their source knee), ±5% dead band, gap growth (gain 10), ratio reduction.
     */
    public static TargetStepPolicy defaults() {
        return new TargetStepPolicy(0.5, 0.05, AllotmentGrowth.gap(10), AllotmentReduction.ratio());
    }

    public long targetMicros(PartitionSignal s) {
        return Math.round(s.recoverMicros() + (s.degradeMicros() - s.recoverMicros()) * targetFraction);
    }

    @Override
    public int step(PartitionSignal s, int allotment) {
        long target = targetMicros(s);
        if (target <= 0) {
            return 0;
        }
        if (s.reductionLatencyMicros() > target * (1 + deadBand)) {
            return -reduction.decrease(s.reductionLatencyMicros(), target, allotment);
        }
        if (s.growthLatencyMicros() < target * (1 - deadBand)) {
            return growth.increase(s.growthLatencyMicros(), target, allotment);
        }
        return 0;
    }
}

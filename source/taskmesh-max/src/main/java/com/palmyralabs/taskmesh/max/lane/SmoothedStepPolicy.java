package com.palmyralabs.taskmesh.max.lane;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * {@link TargetStepPolicy} with a memory per partition (2026-12-03), like the smoothed weights.
 * Between the thresholds (R <= latency <= D) each cycle estimates the allotment that would hit the
 * target, {@code allotment x T / L}, folds it into a smoothed value (weight {@code weight}) and moves
 * the allotment to it only once they differ by a whole thread. Without it a small partition hunted
 * around T: on 12 threads one thread is ~8%, more than the dead band, so two quick blocks grew it to
 * 14 and the smoothed latency cut it back to 11 (bench, 11-15 reversals a run, 42 in 30 minutes).
 *
 * <p>Outside the thresholds the base policy steps at once and the memory is reset to the result:
 * below R (start-up, after a restore) growth is not slowed, above D (overload) the cut is not
 * delayed. The step never exceeds what the base policy would take in that direction, at least one.
 */
public final class SmoothedStepPolicy implements AllotmentStepPolicy {

    private final TargetStepPolicy base;
    private final double weight;
    private final Map<String, Double> desired = new ConcurrentHashMap<>();

    public SmoothedStepPolicy(TargetStepPolicy base, double weight) {
        this.base = base;
        this.weight = Math.min(1, Math.max(0.01, weight));
    }

    @Override
    public int step(PartitionSignal s, int allotment) {
        return base.step(s, allotment);
    }

    @Override
    public int step(String key, PartitionSignal s, int allotment) {
        long target = base.targetMicros(s);
        int baseStep = base.step(s, allotment);
        boolean fast = target <= 0 || s.growthLatencyMicros() < s.recoverMicros()
                || s.reductionLatencyMicros() > s.degradeMicros();
        if (fast) {
            desired.put(key, (double) Math.max(1, allotment + baseStep));
            return baseStep;
        }
        // Above target the smoothed latency speaks (as for reduction), below it the growth latency.
        long latency = s.reductionLatencyMicros() > target ? s.reductionLatencyMicros() : s.growthLatencyMicros();
        double estimate = latency <= 0 ? allotment : (double) allotment * target / latency;
        double smoothed = desired.merge(key, estimate, (old, now) -> (1 - weight) * old + weight * now);
        double gap = smoothed - allotment;
        if (gap >= 1 && s.growthLatencyMicros() < target) {
            return (int) Math.min(Math.floor(gap), Math.max(1, baseStep));
        }
        if (gap <= -1 && s.reductionLatencyMicros() > target) {
            return (int) -Math.min(Math.floor(-gap), Math.max(1, -baseStep));
        }
        return 0;
    }

    /** The smoothed allotment remembered for a partition, or -1. */
    double desired(String key) {
        return desired.getOrDefault(key, -1.0);
    }
}

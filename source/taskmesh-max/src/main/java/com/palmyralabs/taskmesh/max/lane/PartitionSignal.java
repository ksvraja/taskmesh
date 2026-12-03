package com.palmyralabs.taskmesh.max.lane;

/**
 * One partition's health for one cycle, as the consumer measured it (2026-12-03). The consumer owns
 * measurement; the lane owns what the numbers mean for the allotment ({@link AllotmentStepPolicy}).
 *
 * @param growthLatencyMicros    the latency growth is judged on — a recent, conservative reading
 *                               (emgr: the worse of the last two closed blocks)
 * @param reductionLatencyMicros the latency reduction is judged on — a steadier reading that carries
 *                               failures (emgr: the smoothed value, capped)
 * @param recoverMicros          the partition's recover threshold R
 * @param degradeMicros          the partition's degrade threshold D
 */
public record PartitionSignal(long growthLatencyMicros, long reductionLatencyMicros, long recoverMicros,
        long degradeMicros) {
}

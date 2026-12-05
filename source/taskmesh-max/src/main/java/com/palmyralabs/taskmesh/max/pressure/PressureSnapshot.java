package com.palmyralabs.taskmesh.max.pressure;

/**
 * Everything the pressure engine knows and decided for one channel and partition (2026-12-04).
 * Values in the channel's unit; NaN when there is none. {@code partitionKey} is {@code "*"} for a
 * node-wide channel, whose {@code allotment} is the ceiling ({@code -1}: none). {@code newest} is the latest
 * block's body, {@code tail} its p99, {@code p95} its p95, {@code rawMean} its plain mean; {@code steps} counts steps by rule.
 * {@code usageMode}/{@code usageScore}: the {@link UsageModeDetector}'s reading of the source's other users (observed only);
 * {@code usageMembers}: for a detector running several side by side, each one's mode ({@code name:MODE} separated by
 * spaces), else empty.
 */
public record PressureSnapshot(int channel, String partitionKey, String scope, String state, int bandLow,
        int bandHigh, double target, double newest, double smoothed, double failureShare, int newestErrors,
        long readings, long blocks, int openReadings, long lastReadingAgoMillis, int allotment, int active,
        int pool, int lastStep, String lastReason, long lastStepAgoMillis,
        double lastShare, double tail, double p95, double rawMean, java.util.Map<String, Integer> steps, double kb, double msPerKb, double sizeAdj, String usageMode, double usageScore,
        String usageMembers) {
}

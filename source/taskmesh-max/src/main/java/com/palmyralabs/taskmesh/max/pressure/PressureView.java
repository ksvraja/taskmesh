package com.palmyralabs.taskmesh.max.pressure;

import com.palmyralabs.taskmesh.api.PressureBand;

/**
 * What a step model sees when a block closes (2026-12-04; 2026-12-05: the cool-down's {@code growthAllowed} and
 * {@code p95} removed).
 *
 * @param newest    the closed block's mean: steps follow it
 * @param smoothed  the smoothed value over the valid blocks (diagnostics)
 * @param band      the band to keep the readings in
 * @param failing   the newest block's failure share reached the failing share
 * @param block     the closed block's sequence number (1, 2, ...); 0 for a rule-driven step
 * @param tail      the closed block's slowest reading kept out of {@code newest} (about its p99); NaN if none
 * @param saturated the partition filled its allotment since its last growth (growth is granted only then)
 * @param room      threads the lane could still grant it
 * @param mode      the usage mode the detector reads now (the model's growth from R to T follows it); null: unknown
 */
public record PressureView(double newest, double smoothed, PressureBand band, boolean failing, long block, double tail,
        boolean saturated, int room, UsageModeDetector.Mode mode) {

    public PressureView(double newest, double smoothed, PressureBand band, boolean failing, long block) {
        this(newest, smoothed, band, failing, block, Double.NaN, true, Integer.MAX_VALUE, null);
    }
}

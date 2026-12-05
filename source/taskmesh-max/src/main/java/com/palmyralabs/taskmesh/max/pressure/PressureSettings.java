package com.palmyralabs.taskmesh.max.pressure;

import java.util.Map;

import com.palmyralabs.taskmesh.api.PressureBand;

/**
 * The pressure engine's numbers ({@code taskmesh.pressure.*}, 2026-12-04; carried over unchanged from
 * the toolkit's controller).
 */
public record PressureSettings(int slowestKept, long blockSeconds, int minBlockReadings, int blocksKept,
        double alpha, long validSeconds, long silentSeconds, long fadeMinutes, double failingShare,
        int failureFloorFactor, long tickSeconds, Map<Integer, Channel> channels) {

    /** Where a channel's readings are kept and steer. */
    public enum Scope {
        /** Per partition (the task's own, or the one named): steers that partition's allotment. */
        PARTITION,
        /** One for the node, readings of every partition pooled: steers the pool ceiling. */
        NODE
    }

    /**
     * {@code sizeNorm}: correct each block's latency for its document-size mix (2026-12-05; default off).
     * {@code usage}: the {@link UsageModeDetector} spec (null: its defaults); the curved model's growth from R to T
     * follows the mode it reads (2026-12-05: the band scaling by mode, {@code adjust}, was removed).
     */
    public record Channel(Scope scope, PressureBand band, boolean sizeNorm, String usage) {
        public Channel(Scope scope, PressureBand band) {
            this(scope, band, false, null);
        }

        public Channel(Scope scope, PressureBand band, boolean sizeNorm) {
            this(scope, band, sizeNorm, null);
        }
    }

    /**
     * Channel 1 per partition 250-450, channel 2 node-wide 100-250; the rest as decided. 2026-12-05: a block closes
     * every 5 s by time (1 s tick) whatever the rate, the 256 slowest readings kept for the trim,
     * tail and p95, every model rule counts blocks (the clock cool-down was removed); 24 blocks kept. The same as the closed-loop tuning in emgr-calibrate.
     */
    public static PressureSettings defaults() {
        return new PressureSettings(256, 5, 8, 24, 0.3, 180, 30, 15, 0.10, 4, 1,
                Map.of(1, new Channel(Scope.PARTITION, new PressureBand(250, 450)),
                        2, new Channel(Scope.NODE, new PressureBand(100, 250))));
    }
}

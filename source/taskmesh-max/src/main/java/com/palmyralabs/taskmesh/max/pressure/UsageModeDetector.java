package com.palmyralabs.taskmesh.max.pressure;

import java.util.Map;

import com.palmyralabs.taskmesh.api.PressureBand;

/**
 * Reads how busy the source's other users are, block by block, and names it as a usage mode (2026-12-05). It only
 * observes: nothing steers on it yet. One per channel and partition; not thread-safe (the engine holds the cell).
 * The channel's {@code usage} spec configures it; {@code emgr-calibrate --mode replay} runs it over recorded steer
 * data.
 */
public interface UsageModeDetector {

    /** OVERCLOCK: no other users. NORMAL: ordinary use. COURTESY: the other users are busy. */
    enum Mode { OVERCLOCK, NORMAL, COURTESY }

    /**
     * One closed block as a detector sees it. {@code body}, {@code p95}, {@code p99} in the channel's unit (NaN when
     * the block had too few readings); {@code seconds} the time since the previous block closed (NaN for the first);
     * {@code inFlight} the fetches in flight on the source over the block, {@code readings / seconds x body / 1000}
     * for a channel in ms, scaled to every node on the partition when the application tells the engine how.
     */
    record Block(long atNanos, double body, double p95, double p99, int readings, double seconds, double inFlight) {
    }

    /** Takes one closed block; returns the mode after it. */
    Mode add(Block block, PressureBand band);

    Mode mode();

    /** The detector's score after the last block (its meaning is the implementation's); NaN while it cannot say. */
    double score();

    /** For a detector running several side by side: each one's mode by name; empty otherwise. */
    default Map<String, Mode> members() {
        return Map.of();
    }

    /**
     * The detector for a channel's usage spec: {@code kind=cussr} (the only kind, and the default; case ignored).
     * Its keys: l0, lat (the score) and q, n, b, sigma, up, down, fill (the tests).
     */
    static UsageModeDetector of(String spec) {
        Map<String, String> kv = CurvedPressureModel.Settings.keys(spec);
        String kind = kv.getOrDefault("kind", "cussr");
        if (!kind.equalsIgnoreCase("cussr")) {
            throw new IllegalArgumentException("usage kind must be cussr, not '" + kind + "'");
        }
        return new CusSrDetector(spec);
    }
}

package com.palmyralabs.taskmesh.max.pressure;

import java.util.LinkedHashMap;
import java.util.Map;

import com.palmyralabs.taskmesh.api.PressureBand;

/**
 * {@code kind=cussr}, the usage-mode detector (2026-12-05; chosen over a sine-aged window with fixed or curved
 * hold, p95/p99 tail scoring, EWMA, an HMM, and each test alone): CUSUM and Shiryaev-Roberts
 * ({@link ChangePointDetector}) on the same blocks, combined by a fixed
 * rule that leans to the safe side (2026-12-05): COURTESY when either reads it (slowing down is safe), OVERCLOCK only
 * when both read it (speeding up is the risk), else NORMAL. The rule is not configurable; the spec's keys (l0, the
 * levels, thresholds) go to both tests.
 *
 * <p>Replayed over 25-minute runs with 5-minute phases (wide band 250-450): users' export COURTESY 97%, 10 s after it
 * began; back to NORMAL 10 s after it ended; users gone OVERCLOCK 97% within 10 s; a source 1.3x slower COURTESY 86%
 * (CUSUM alone 69%, Shiryaev-Roberts alone 66%), 1.5x slower 97%; 4-6 mode changes per 25 minutes (12 runs at 64
 * threads, confirmed on 6 at 128 threads). Live and replayed modes agree within one block.
 */
public final class CusSrDetector implements UsageModeDetector {

    private final UsageModeDetector cusum;
    private final UsageModeDetector sr;
    private Mode mode = Mode.NORMAL;

    public CusSrDetector(String spec) {
        LoadShareScore share = new LoadShareScore(spec);
        this.cusum = new ChangePointDetector(ChangePointDetector.Settings.parse(spec, false), share);
        this.sr = new ChangePointDetector(ChangePointDetector.Settings.parse(spec, true), share);
    }

    /** The fixed rule: either one for COURTESY, both for OVERCLOCK. */
    static Mode combine(Mode a, Mode b) {
        if (a == Mode.COURTESY || b == Mode.COURTESY) {
            return Mode.COURTESY;
        }
        return a == Mode.OVERCLOCK && b == Mode.OVERCLOCK ? Mode.OVERCLOCK : Mode.NORMAL;
    }

    @Override
    public Mode add(Block block, PressureBand band) {
        mode = combine(cusum.add(block, band), sr.add(block, band));
        return mode;
    }

    @Override
    public Mode mode() {
        return mode;
    }

    /** The block's load-share score u (both tests read the same). */
    @Override
    public double score() {
        return cusum.score();
    }

    @Override
    public Map<String, Mode> members() {
        Map<String, Mode> out = new LinkedHashMap<>();
        out.put("cusum", cusum.mode());
        out.put("sr", sr.mode());
        return out;
    }
}

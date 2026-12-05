package com.palmyralabs.taskmesh.max.pressure;

import java.util.Locale;
import java.util.Map;

import com.palmyralabs.taskmesh.api.PressureBand;

/**
 * CUSUM or Shiryaev-Roberts: the load-share score u of each block ({@link LoadShareScore}) watched by a sequential
 * change-point test (2026-12-05). The two halves of {@link CusSrDetector}; not a usage kind of its own.
 *
 * <p>Three levels of u: quiet {@code q} (no other users), normal {@code n}, busy {@code b}; u is taken as normal
 * noise of spread {@code sigma} around the current mode's level. For each way the mode may move, the log-likelihood
 * ratio of a block, "moved" against "stayed", is {@code (to - from) x (u - (from + to) / 2) / sigma^2}; the test
 * adds them up and moves the mode when the sum passes its threshold:
 * <ul>
 * <li>CUSUM: {@code S = max(0, S + llr)}, moves when {@code S > ln(A)};</li>
 * <li>Shiryaev-Roberts: {@code R = (1 + R) x exp(llr)}, moves when {@code R > A}.</li>
 * </ul>
 * Going up (to COURTESY, or OVERCLOCK back to NORMAL) uses {@code up}; stepping back (COURTESY to NORMAL, NORMAL to
 * OVERCLOCK) uses {@code down}, larger, so more evidence of calm is needed than of trouble. OVERCLOCK also needs
 * our fetches in flight at or above {@code fill} x l0 (we filled the room). Every statistic restarts when the mode
 * moves. Without l0: NORMAL, score NaN.
 */
final class ChangePointDetector implements UsageModeDetector {

    public record Settings(boolean sr, double quiet, double normal, double busy, double sigma, double up, double down,
            double fill) {

        /** Keys: q, n, b, sigma, up, down, fill (plus the load-share keys l0 and lat, read by the score). */
        public static Settings parse(String spec, boolean sr) {
            Map<String, String> kv = CurvedPressureModel.Settings.keys(spec);
            return new Settings(sr,
                    Double.parseDouble(kv.getOrDefault("q", "-0.1")),
                    Double.parseDouble(kv.getOrDefault("n", "0.3")),
                    Double.parseDouble(kv.getOrDefault("b", "0.7")),
                    Double.parseDouble(kv.getOrDefault("sigma", "0.25")),
                    Double.parseDouble(kv.getOrDefault("up", "5")),
                    Double.parseDouble(kv.getOrDefault("down", "20")),
                    Double.parseDouble(kv.getOrDefault("fill", "0.8")));
        }

        @Override
        public String toString() {
            return String.format(Locale.ROOT, "kind=%s,q=%s,n=%s,b=%s,sigma=%s,up=%s,down=%s,fill=%s", sr ? "sr" : "cusum",
                    quiet, normal, busy, sigma, up, down, fill);
        }
    }

    private final Settings s;
    private final LoadShareScore share;
    private double toBusy;
    private double fromBusy;
    private double toQuiet;
    private double fromQuiet;
    private double score = Double.NaN;
    private Mode mode = Mode.NORMAL;

    public ChangePointDetector(Settings settings, LoadShareScore share) {
        this.s = settings;
        this.share = share;
    }

    private double llr(double u, double from, double to) {
        return (to - from) * (u - (from + to) / 2) / (s.sigma() * s.sigma());
    }

    /** One step of the test; the new statistic. */
    private double step(double stat, double llr) {
        return s.sr() ? (1 + stat) * Math.exp(Math.min(50, llr)) : Math.max(0, stat + llr);
    }

    private boolean passed(double stat, double threshold) {
        return stat > (s.sr() ? threshold : Math.log(threshold));
    }

    @Override
    public Mode add(Block block, PressureBand band) {
        double u = share.of(block.body(), block.inFlight(), band);
        if (Double.isNaN(u)) {
            score = Double.NaN;
            return mode;
        }
        score = u;
        boolean full = block.inFlight() >= s.fill() * share.l0();
        Mode next = mode;
        if (mode != Mode.COURTESY) {
            toBusy = step(toBusy, llr(u, s.normal(), s.busy()));
            if (passed(toBusy, s.up())) {
                next = Mode.COURTESY;
            }
        }
        if (next == mode) {
            switch (mode) {
                case COURTESY -> {
                    fromBusy = step(fromBusy, llr(u, s.busy(), s.normal()));
                    if (passed(fromBusy, s.down())) {
                        next = Mode.NORMAL;
                    }
                }
                case OVERCLOCK -> {
                    fromQuiet = step(fromQuiet, llr(u, s.quiet(), s.normal()));
                    if (passed(fromQuiet, s.up())) {
                        next = Mode.NORMAL;
                    }
                }
                case NORMAL -> {
                    toQuiet = full ? step(toQuiet, llr(u, s.normal(), s.quiet())) : 0;
                    if (passed(toQuiet, s.down())) {
                        next = Mode.OVERCLOCK;
                    }
                }
            }
        }
        if (next != mode) {
            toBusy = fromBusy = toQuiet = fromQuiet = 0;
            mode = next;
        }
        return mode;
    }

    @Override
    public Mode mode() {
        return mode;
    }

    @Override
    public double score() {
        return score;
    }
}

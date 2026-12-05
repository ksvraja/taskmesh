package com.palmyralabs.taskmesh.max.pressure;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.DoubleUnaryOperator;

import com.palmyralabs.taskmesh.api.PressureBand;

/**
 * The CURVED step model (2026-12-05), on short (5 s) blocks. Band {@code R-D} (low-high) plus a constant floor S
 * (the latency at no load); T = (R + D) / 2; the hold band is {@code T +/- x T}.
 *
 * <ul>
 * <li><b>Degradation, on 1 or 3 blocks.</b> The latest block above D: cut at once to {@code n (T / L)^dPow}. The
 * latest block clearly above the hold band (beyond {@code oneBlockNoise x sigma}): {@code - round(n (1 - T / L))}.
 * Every cut is rounded to the nearest thread, at least one (2026-12-05: {@code ceil} cut small pools by more than
 * their share, e.g. 6 -> 3 where 35 -> 23).
 * Else the mean of the latest {@code cutBlocks} (3) above the hold band: the same proportional cut. The
 * {@code settleBlocks} after a cut are not counted (the running tasks still finish on the old threads).</li>
 * <li><b>Increase, on 9 blocks.</b> The mean of the latest {@code growBlocks} (9) below the hold band, and at least
 * {@code growFresh} blocks since the last step, each below it: {@code + max(1, ceil(n (gMin + (gMax - gMin) f(u))))},
 * u = 1 at S, 0 at the hold band's bottom; capped at {@code slowAfter x n} once the band has been reached.</li>
 * <li><b>Noise, on 24 blocks.</b> sigma = RMS of consecutive block differences / sqrt 2 over the latest
 * {@code noiseBlocks} (24): decides when one block is enough to cut.</li>
 * <li><b>Failing</b>: cut at once to {@code n x T / newest}.</li>
 * </ul>
 * f is a partial range of a base function, normalised to run 0 to 1 ({@link Curve}).
 */
public final class CurvedPressureModel implements PressureModel {

    /**
     * {@code base:from:to}, e.g. {@code sin:0:pi/2}: a partial range of a base function (sin, log, sqrt; 2026-12-05:
     * the other bases and joined curves, tried during tuning, were removed), normalised to run 0 to 1.
     */
    public record Curve(String base, double from, double to) {

        public static Curve parse(String text) {
            String[] p = text.trim().split(":");
            if (p.length != 3) {
                throw new IllegalArgumentException("a curve is written base:from:to, e.g. sin:0:pi/2, not '" + text + "'");
            }
            Curve c = new Curve(p[0].trim().toLowerCase(Locale.ROOT), number(p[1]), number(p[2]));
            c.fn(); // validates the base
            return c;
        }

        private static double number(String s) {
            String t = s.trim().toLowerCase(Locale.ROOT).replace(" ", "");
            double sign = 1;
            if (t.startsWith("-")) {
                sign = -1;
                t = t.substring(1);
            }
            if (t.startsWith("pi")) {
                String rest = t.substring(2);
                return sign * (rest.startsWith("/") ? Math.PI / Double.parseDouble(rest.substring(1)) : Math.PI);
            }
            return sign * Double.parseDouble(t);
        }

        DoubleUnaryOperator fn() {
            return switch (base) {
                case "sin" -> Math::sin;
                case "log" -> Math::log;
                case "sqrt" -> Math::sqrt;
                default -> throw new IllegalArgumentException("unknown curve base '" + base + "'");
            };
        }

        /** The curve on [0, 1], from 0 to 1. */
        public DoubleUnaryOperator normalised() {
            DoubleUnaryOperator f = fn();
            double fa = f.applyAsDouble(from);
            double fb = f.applyAsDouble(to);
            return u -> (f.applyAsDouble(from + (to - from) * Math.min(1, Math.max(0, u))) - fa) / (fb - fa);
        }

        /** The normalised curve at {@code u} without holding u to [0, 1]: past 1 it carries on along the base function. */
        public double extended(double u) {
            DoubleUnaryOperator f = fn();
            double fa = f.applyAsDouble(from);
            return (f.applyAsDouble(from + (to - from) * u) - fa) / (f.applyAsDouble(to) - fa);
        }

        @Override
        public String toString() {
            return base + ":" + from + ":" + to;
        }
    }

    /** The model's numbers; see the class comment. The tuned values are {@link #TUNED} (2026-12-05). */
    public record Settings(double floorMs, double x, Curve growth, double gMax, double gMin, double slowAfter,
            double dPow, int cutBlocks, double oneBlockNoise, int settleBlocks, int growBlocks, int growFresh,
            int noiseBlocks, boolean wholeThreads, double tailRatio, int tailBlocks, int tailRun, double tailCut,
            double tailLimit, int tailProbe, double tailKeep, double growGap, double freshCeil, Curve oldCurve,
            double oldMin, double[] umGrow) {

        /** The key=value pairs of an option spec, e.g. {@code growth=log:1:8,gMax=0.7,fc=0,whole=true}. */
        public static java.util.Map<String, String> keys(String spec) {
            java.util.Map<String, String> kv = new java.util.LinkedHashMap<>();
            if (spec != null && !spec.isBlank()) {
                for (String p : spec.split(",")) {
                    String[] a = p.split("=", 2);
                    if (a.length == 2) {
                        kv.put(a[0].trim(), a[1].trim());
                    }
                }
            }
            return kv;
        }

        /**
         * Settings from an option spec (2026-12-05: shared by the closed-loop harness and emgr-calibrate's steer
         * mode); unnamed keys keep their defaults. Keys: floor, x, growth, gMax, gMin, slowAfter, dPow, cutN, kOne,
         * settle, growN, growFresh, noiseN, whole, tailR, tailB, tailRun, tailCut, tailLim, probe, keep, gap, fc,
         * oldCurve ({@code none}: off), oldMin, umGrow (COURTESY:NORMAL:OVERCLOCK, e.g. {@code 0.5:1:1}). Unknown keys are
         * ignored (2026-12-05: ocN.., creep, creepN, oneRun, pct, umCutCurve, umCutMin were removed).
         */
        public static Settings parse(String spec) {
            Settings s = defaults();
            java.util.Map<String, String> kv = keys(spec);
            return new Settings(
                    Double.parseDouble(kv.getOrDefault("floor", "" + s.floorMs())),
                    Double.parseDouble(kv.getOrDefault("x", "" + s.x())),
                    kv.containsKey("growth") ? Curve.parse(kv.get("growth")) : s.growth(),
                    Double.parseDouble(kv.getOrDefault("gMax", "" + s.gMax())),
                    Double.parseDouble(kv.getOrDefault("gMin", "" + s.gMin())),
                    Double.parseDouble(kv.getOrDefault("slowAfter", "" + s.slowAfter())),
                    Double.parseDouble(kv.getOrDefault("dPow", "" + s.dPow())),
                    Integer.parseInt(kv.getOrDefault("cutN", "" + s.cutBlocks())),
                    Double.parseDouble(kv.getOrDefault("kOne", "" + s.oneBlockNoise())),
                    Integer.parseInt(kv.getOrDefault("settle", "" + s.settleBlocks())),
                    Integer.parseInt(kv.getOrDefault("growN", "" + s.growBlocks())),
                    Integer.parseInt(kv.getOrDefault("growFresh", "" + s.growFresh())),
                    Integer.parseInt(kv.getOrDefault("noiseN", "" + s.noiseBlocks())),
                    Boolean.parseBoolean(kv.getOrDefault("whole", "" + s.wholeThreads())),
                    Double.parseDouble(kv.getOrDefault("tailR", "" + s.tailRatio())),
                    Integer.parseInt(kv.getOrDefault("tailB", "" + s.tailBlocks())),
                    Integer.parseInt(kv.getOrDefault("tailRun", "" + s.tailRun())),
                    Double.parseDouble(kv.getOrDefault("tailCut", "" + s.tailCut())),
                    Double.parseDouble(kv.getOrDefault("tailLim", "" + s.tailLimit())),
                    Integer.parseInt(kv.getOrDefault("probe", "" + s.tailProbe())),
                    Double.parseDouble(kv.getOrDefault("keep", "" + s.tailKeep())),
                    Double.parseDouble(kv.getOrDefault("gap", "" + s.growGap())),
                    Double.parseDouble(kv.getOrDefault("fc", "" + s.freshCeil())),
                    !kv.containsKey("oldCurve") ? s.oldCurve()
                            : kv.get("oldCurve").equalsIgnoreCase("none") ? null : Curve.parse(kv.get("oldCurve").replace('_', ':')),
                    Double.parseDouble(kv.getOrDefault("oldMin", "" + s.oldMin())),
                    kv.containsKey("umGrow") ? java.util.Arrays.stream(kv.get("umGrow").split(":"))
                            .mapToDouble(Double::parseDouble).toArray() : s.umGrow());
        }

        public static Settings defaults() {
            return new Settings(50, 0.05, Curve.parse("sin:0:pi/2"), 0.50, 0.03, 0.25, 1.5, 3, 1.5, 2, 9, 2, 24, false,
                    5, 6, 4, 0.10, 0.30, 12, 0.5, 0.05, -0.05, null, 1.0, null);
        }
    }

    private final Settings s1;
    private final Settings s2;                          // from R up (the hold band's bottom); s1 when one stage
    private final ThreadLocal<Settings> active;
    private final DoubleUnaryOperator f;
    private final Map<String, State> states = new ConcurrentHashMap<>();

    private static final class State {
        final List<Double> blocks = new ArrayList<>();  // block means, oldest first
        final List<Boolean> flags = new ArrayList<>();  // block's tail above tailRatio x its body
        String rule;
        int tailStart = -1;                              // the allotment when the tail began; -1: no tail
        int tailCap = -1;                                // the allotment the tail cuts left: growth stops there
        int probe;                                       // blocks since a tail cut, while judging it; 0: not judging
        int probeFlags;
        int probeCut;
        double probeBefore;
        boolean tailOff;                                 // the tail did not thin after a cut: not ours
        final List<Integer> allots = new ArrayList<>(); // the allotment at each block
        long blockNo;
        int prevSince = 1_000_000;                       // before the last step: restored when the lane refuses it
        int prevSign;
        int sinceStep = 1_000_000;                       // blocks closed since the last step
        int lastSign;
        boolean reached;
        long lastBlock = -1;
        double lastShare;
    }

    public CurvedPressureModel(Settings settings) {
        this(settings, settings);
    }

    /**
     * Two stages (2026-12-05): {@code stage1} while a block's latency is below R (the climb from the start to R),
     * {@code stage2} from R up (the climb from R to T and holding there). The curves stay {@code stage1}'s.
     */
    public CurvedPressureModel(Settings stage1, Settings stage2) {
        this.s1 = stage1;
        this.s2 = stage2;
        this.active = ThreadLocal.withInitial(() -> stage1);
        this.f = stage1.growth().normalised();
    }

    /** From an option spec: stage 2 is the spec with its {@code s2.} keys laid over it, e.g. {@code s2.gap=0.02}. */
    public static CurvedPressureModel parse(String spec) {
        Map<String, String> kv = Settings.keys(spec);
        Map<String, String> two = new java.util.LinkedHashMap<>();
        kv.forEach((k, val) -> {
            if (!k.startsWith("s2.")) {
                two.put(k, val);
            }
        });
        boolean staged = false;
        for (Map.Entry<String, String> e : kv.entrySet()) {
            if (e.getKey().startsWith("s2.")) {
                two.put(e.getKey().substring(3), e.getValue());
                staged = true;
            }
        }
        Settings one = Settings.parse(spec);
        if (!staged) {
            return new CurvedPressureModel(one);
        }
        StringBuilder b = new StringBuilder();
        two.forEach((k, val) -> b.append(b.length() == 0 ? "" : ",").append(k).append('=').append(val));
        return new CurvedPressureModel(one, Settings.parse(b.toString()));
    }

    /** The settings of the stage the current block is in. */
    private Settings s() {
        return active.get();
    }

    /**
     * The tuned model (2026-12-05, closed-loop runs on 128 and 223 against perfmock, L2/L3/L4 25-minute days):
     * LOG growth, growing up to 5% below T, tail at p99 above 5x the body; two stages: below R 3 blocks of history
     * and the older-blocks curve (blocks 4-9 scale the step from full at R to a quarter at T), from R up 9 blocks;
     * growth from R to T at half size in COURTESY, full in NORMAL and OVERCLOCK.
     */
    public static final String TUNED = "growth=log:1:8,gMax=0.7,gMin=0.02,slowAfter=0.2,whole=true,floor=230,"
            + "gap=0.05,fc=0,tailR=5,growN=3,s2.growN=9,oldCurve=sin:0:pi/2,oldMin=0.25,s2.oldCurve=none,umGrow=0.5:1:1";

    /** The tuned model ({@link #TUNED}). */
    public static CurvedPressureModel defaults() {
        return parse(TUNED);
    }

    /** The tuned model with {@code override} (an option spec, e.g. {@code s2.growN=6}; blank: none) laid over it. */
    public static CurvedPressureModel tuned(String override) {
        return override == null || override.isBlank() ? defaults() : parse(TUNED + "," + override);
    }

    public Settings settings() {
        return s1;
    }

    /** T = (R + D) / 2. */
    @Override
    public double target(PressureBand band) {
        return (band.low() + band.high()) / 2.0;
    }

    @Override
    public int step(String key, PressureView v, int current) {
        State st = states.computeIfAbsent(key, k -> new State());
        synchronized (st) {
            double t = target(v.band());
            double newest = v.newest();
            active.set(!Double.isNaN(newest) && newest >= v.band().low() ? s2 : s1);
            if (v.failing()) {
                st.rule = "failing";
                st.sinceStep = 0;
                st.lastSign = -1;
                int keep = (int) Math.floor(current * t / Math.max(newest, 1));
                return -Math.max(1, current - keep);
            }
            if (v.block() > 0) {
                if (v.block() <= st.lastBlock) {
                    return 0;
                }
                st.lastBlock = v.block();
            }
            st.sinceStep++;
            st.blocks.add(newest);
            double tv = v.tail();
            st.flags.add(!Double.isNaN(tv) && tv > s().tailRatio() * newest);
            st.allots.add(current);
            st.blockNo++;
            int keep = Math.max(Math.max(s().noiseBlocks(), s().growBlocks()), s().cutBlocks());
            while (st.blocks.size() > keep) {
                st.blocks.remove(0);
                st.flags.remove(0);
                st.allots.remove(0);
            }
            int step = decide(st, v, current, t, v.band().high());
            if (step != 0) {
                st.prevSince = st.sinceStep;
                st.prevSign = st.lastSign;
                st.sinceStep = 0;
                st.lastSign = Integer.signum(step);
            }
            return step;
        }
    }

    private int decide(State st, PressureView v, int n, double t, double d) {
        List<Double> b = st.blocks;
        double newest = b.get(b.size() - 1);
        double lo = t * (1 - s().x());
        double hi = t * (1 + s().x());
        if (newest >= lo) {
            st.reached = true;
        }
        // blocks that describe the current threads: after a cut the first ones still carry the old threads
        int valid = Math.min(b.size(), st.lastSign < 0 ? st.sinceStep - s().settleBlocks() : st.sinceStep);
        if (valid >= 1 && newest > d) {
            st.rule = "cut:above-D";
            return -Math.max(1, (int) Math.round(n * (1 - Math.pow(t / newest, s().dPow()))));
        }
        if (valid >= 1 && s().oneBlockNoise() > 0) {
            double sigma = sigma(b, s().noiseBlocks());
            if (sigma > 0 && newest > hi + s().oneBlockNoise() * sigma) {     // the newest block, clearly above
                st.rule = "cut:one-block";
                return -fitCut(Math.max(1, (int) Math.round(n * (1 - t / newest))), newest, n, lo);
            }
        }
        if (valid >= s().cutBlocks()) {
            double m = mean(b, s().cutBlocks());
            if (m > hi) {
                st.rule = "cut:3-block";
                return -fitCut(Math.max(1, (int) Math.round(n * (1 - t / m))), m, n, lo);
            }
        }
        if (s().tailCut() > 0) {
            int all = count(st.flags, st.flags.size());
            boolean flagged = st.flags.get(st.flags.size() - 1);
            if (all == 0) {
                st.tailStart = -1;          // the tail is fully gone: a later one starts over
                st.tailCap = -1;
                st.tailOff = false;
            }
            if (st.probe > 0) {
                // after a tail cut: did it thin the tail? If not, the tail is not ours: undo and stop cutting for it
                st.probe++;
                st.probeFlags += flagged ? 1 : 0;
                if (st.probe > s().tailProbe()) {
                    double after = (double) st.probeFlags / s().tailProbe();
                    int k = st.probeCut;
                    st.probe = 0;
                    if (after > s().tailKeep() * st.probeBefore) {
                        st.tailOff = true;
                        st.tailCap = -1;
                        st.rule = "grow:tail-undo";
                        return k;
                    }
                } else {
                    return 0;               // measuring: hold
                }
            }
            if (!st.tailOff) {
                // the slowest fetches pulling away from the body: fresh blocks only, so each cut needs new evidence
                int w = Math.min(valid, st.flags.size());
                int fresh = count(st.flags, w);
                boolean run = w >= s().tailRun() && count(st.flags, s().tailRun()) == s().tailRun();
                if (fresh > s().tailBlocks() || run) {
                    if (st.tailStart < 0) {
                        st.tailStart = n;
                    }
                    int k = Math.max(1, (int) Math.ceil(n * s().tailCut()));
                    if (s().tailLimit() > 0) {
                        k = Math.min(k, n - (int) Math.ceil(st.tailStart * (1 - s().tailLimit())));
                    }
                    if (k > 0) {
                        st.rule = "cut:p99-tail";
                        st.tailCap = n - k;
                        if (s().tailProbe() > 0) {
                            st.probe = 1;
                            st.probeFlags = 0;
                            st.probeCut = k;
                            st.probeBefore = (double) Math.max(fresh, run ? s().tailRun() : 0) / Math.max(1, w);
                        }
                        return -k;
                    }
                }
                if (all > s().tailBlocks() && st.tailCap > 0 && n >= st.tailCap) {
                    return 0;   // the tail (ours) is still active: no growth past where its cuts left the allotment
                }
            }
            if (all <= s().tailBlocks()) {
                st.tailCap = -1;
            }
        }
        if (!v.saturated()) {
            return 0;       // growth is granted only once every allotted thread ran: wait for it
        }
        if (b.size() < s().growBlocks() || valid < s().growFresh()) {
            return 0;
        }
        double level = mean(b, s().growBlocks());
        double gl = t * (1 - s().growGap());      // growth fills up to here (the hold band's bottom by default)
        if (max(b, Math.min(valid, s().growBlocks())) >= t * (1 + s().freshCeil())) {
            return 0;
        }
        if (level >= gl) {
            return 0;
        }
        double floor = Math.min(s().floorMs(), lo - 1);
        double u = Math.max(0, (lo - level) / (lo - floor));
        double share = s().gMin() + (s().gMax() - s().gMin()) * f.applyAsDouble(u);
        if (st.reached) {
            share = Math.min(share, s().slowAfter());
        }
        st.lastShare = share;
        st.rule = "grow";
        if (s().umGrow() != null && v.mode() != null && newest >= v.band().low()) {
            share *= s().umGrow()[Math.min(s().umGrow().length - 1, 2 - v.mode().ordinal())];   // R to T: by usage mode
        }
        int g = Math.max(1, (int) Math.ceil(n * share * olderFactor(b, v.band().low(), t)));
        if (s().wholeThreads()) {
            // never step over the hold band's top. A saturated source holds L = n / X (Little's law), so one thread
            // adds newest / n; measured on the newest block, which already carries the last step (2026-12-05: the
            // straight line from the floor reckoned ~1 ms a thread where the source added ~6, and growth ran past T).
            // Granted growth is at least one thread: a small pool is rarely saturated, and one is the smallest step
            g = Math.max(1, Math.min(g, (int) Math.floor(n * (hi / newest - 1))));
        }
        if (st.tailCap > 0 && count(st.flags, st.flags.size()) > s().tailBlocks()) {
            g = Math.min(g, st.tailCap - n);
        }
        return Math.max(0, g);
    }

    /**
     * How much of the step the older blocks allow (2026-12-05), with {@code oldCurve} set: the mean of the blocks
     * before the newest {@code growN} (up to 9 blocks back) placed between R (1: calm before, full step) and T
     * ({@code oldMin}: loaded just before), along the curve. No older blocks yet: 1.
     */
    private double olderFactor(List<Double> b, double r, double t) {
        if (s().oldCurve() == null) {
            return 1;
        }
        int newest = s().growBlocks();
        double sum = 0;
        int k = 0;
        for (int i = b.size() - 1 - newest; i >= 0 && i >= b.size() - 9; i--) {
            sum += b.get(i);
            k++;
        }
        if (k == 0 || t <= r) {
            return 1;
        }
        double h = Math.max(0, Math.min(1, (sum / k - r) / (t - r)));
        return 1 - (1 - s().oldMin()) * s().oldCurve().normalised().applyAsDouble(h);
    }

    /** Latency one thread adds, on a straight line from S (no load) to the reading at n threads. */
    private double perThread(double latency, int n) {
        return Math.max(1e-6, (latency - Math.min(s().floorMs(), latency - 1)) / Math.max(1, n));
    }

    /** With whole threads: the cut that keeps the latency above the hold band's bottom; 0 if even one would not. */
    private int fitCut(int k, double latency, int n, double lo) {
        if (!s().wholeThreads()) {
            return k;
        }
        return Math.min(k, (int) Math.floor((latency - lo) / perThread(latency, n)));
    }

    @Override
    public void refused(String key) {
        State st = states.get(key);
        if (st == null) {
            return;
        }
        synchronized (st) {
            st.sinceStep = st.prevSince;
            st.lastSign = st.prevSign;
        }
    }

    private static int count(List<Boolean> f, int k) {
        int c = 0;
        for (int i = Math.max(0, f.size() - k); i < f.size(); i++) {
            c += f.get(i) ? 1 : 0;
        }
        return c;
    }

    @Override
    public String rule(String key) {
        State st = states.get(key);
        return st == null ? null : st.rule;
    }

    private static double mean(List<Double> b, int k) {
        int from = Math.max(0, b.size() - k);
        double sum = 0;
        for (int i = from; i < b.size(); i++) {
            sum += b.get(i);
        }
        return sum / (b.size() - from);
    }

    private static double max(List<Double> b, int k) {
        double m = 0;
        for (int i = Math.max(0, b.size() - k); i < b.size(); i++) {
            m = Math.max(m, b.get(i));
        }
        return m;
    }

    /** RMS of consecutive differences / sqrt 2 over the latest k blocks: the block-to-block noise. */
    private static double sigma(List<Double> b, int k) {
        int from = Math.max(0, b.size() - k);
        if (b.size() - from < 3) {
            return 0;
        }
        double ss = 0;
        for (int i = from + 1; i < b.size(); i++) {
            double dlt = b.get(i) - b.get(i - 1);
            ss += dlt * dlt;
        }
        return Math.sqrt(ss / (b.size() - from - 1) / 2);
    }

    /** The last growth share used (diagnostics). */
    @Override
    public double lastShare(String key) {
        State st = states.get(key);
        return st == null ? 0 : st.lastShare;
    }

    /** Drops a key's history: the next climb starts with quick growth again. */
    @Override
    public void forget(String key) {
        states.remove(key);
    }
}

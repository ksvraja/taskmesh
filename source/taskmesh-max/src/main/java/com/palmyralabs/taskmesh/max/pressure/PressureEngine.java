package com.palmyralabs.taskmesh.max.pressure;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import com.palmyralabs.taskmesh.api.PressureBand;
import com.palmyralabs.taskmesh.api.PressureBands;
import com.palmyralabs.taskmesh.api.PressureKind;
import com.palmyralabs.taskmesh.api.PressureSink;
import com.palmyralabs.taskmesh.api.TaskRef;

import lombok.extern.slf4j.Slf4j;

/**
 * The partitioned lane's regulator (decided 2026-12-04; moved here from the toolkit's controller).
 * Tasks report {@code int} readings on numbered channels; each channel keeps them per partition (or
 * for the node) in blocks, and keeps them inside its {@link PressureBand} with a {@link PressureModel}.
 *
 * <ul>
 * <li><b>On a block's close</b> (at {@code block-readings}, on the reporting thread; or on the timer
 * once {@code block-seconds} old with {@code min-block-readings}): the model's step is applied at once —
 * a partition's allotment, or the node's ceiling.</li>
 * <li><b>On the timer</b> ({@code tick-seconds}), the time rules: a held partition is left alone and
 * its silence clock restarts after the hold; a partition running but silent for {@code silent-seconds}
 * is cut as failing; one restarting on expired readings whose last block was past high or failing is
 * cut once as failing (else neutral); idle for {@code fade-minutes}: forgotten. Then the lane's cycle
 * (live window, pool).</li>
 * </ul>
 * Thread-safe: each channel-partition cell is locked while it records or decides.
 */
@Slf4j
public final class PressureEngine implements AutoCloseable {

    /** The key of a node-wide channel's single cell. */
    public static final String NODE_KEY = "*";

    private final PressureSettings settings;
    private final SteeredLane lane;
    private final PressureModel model;
    private final String nodeId;
    private final Map<Integer, Map<String, Cell>> cells = new ConcurrentHashMap<>();
    private final Set<Integer> warnedChannels = ConcurrentHashMap.newKeySet();
    private volatile PressureBands bands = PressureBands.NONE;
    private volatile Supplier<Set<String>> held = Set::of;
    private volatile int ceiling = Integer.MAX_VALUE;
    private ScheduledExecutorService timer;
    private volatile java.util.function.LongSupplier clock = System::nanoTime;

    private final class Cell {
        final int channel;
        final String key;
        final PressureSettings.Scope scope;
        final PressureTracker tracker;
        String state = "NEW";
        long lastStepNanos;
        int lastStep;
        String lastReason = "-";
        double lastTail = Double.NaN;
        final java.util.Map<String, Integer> steps = new java.util.TreeMap<>();
        long lastHeldNanos;
        boolean staleLowApplied;
        final UsageModeDetector usage;
        long lastBlockNanos;

        Cell(int channel, String key, PressureSettings.Scope scope) {
            this.channel = channel;
            this.key = key;
            this.scope = scope;
            PressureSettings.Channel ch = settings.channels().get(channel);
            this.tracker = new PressureTracker(settings.slowestKept(), settings.blocksKept(), settings.alpha(),
                    ch != null && ch.sizeNorm());
            this.usage = UsageModeDetector.of(ch == null ? null : ch.usage());
        }

        String modelKey() {
            return channel + "/" + key;
        }
    }

    private volatile java.util.function.ToDoubleFunction<String> inFlightScale;

    public PressureEngine(PressureSettings settings, SteeredLane lane, PressureModel model, String nodeId) {
        this.settings = settings;
        this.lane = lane;
        this.model = model;
        this.nodeId = nodeId;
    }

    /** The application's per-partition bands (null: configured bands only). */
    public void setBands(PressureBands bands) {
        this.bands = bands == null ? PressureBands.NONE : bands;
    }

    /**
     * For the usage-mode detector: how many times this node's load the whole partition carries (e.g. the cluster's
     * running tasks of the partition over this node's), so other nodes do not read as other users. Null or a
     * non-positive answer: 1. Node-wide channels are not scaled.
     */
    public void setInFlightScale(java.util.function.ToDoubleFunction<String> scale) {
        this.inFlightScale = scale;
    }

    private double inFlightScale(Cell c) {
        if (inFlightScale == null || c.scope != PressureSettings.Scope.PARTITION) {
            return 1;
        }
        try {
            double f = inFlightScale.applyAsDouble(c.key);
            return f > 0 && Double.isFinite(f) ? f : 1;
        } catch (RuntimeException e) {
            log.debug("in-flight scale failed for {}; using 1", c.key, e);
            return 1;
        }
    }

    private static String members(UsageModeDetector d) {
        StringBuilder sb = new StringBuilder();
        d.members().forEach((k, v) -> sb.append(sb.isEmpty() ? "" : " ").append(k).append(':').append(v.name()));
        return sb.toString();
    }

    /** The partitions held right now (paused): readings of theirs do not steer. */
    public void setHeld(Supplier<Set<String>> held) {
        this.held = held == null ? Set::of : held;
    }

    /** Tests: a clock in nanoseconds. */
    void setClock(java.util.function.LongSupplier clock) {
        this.clock = clock;
    }

    public synchronized void start() {
        if (timer != null) {
            return;
        }
        timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "taskmesh-pressure");
            t.setDaemon(true);
            return t;
        });
        long tick = Math.max(1, settings.tickSeconds());
        timer.scheduleWithFixedDelay(() -> {
            try {
                tick(clock.getAsLong());
            } catch (RuntimeException e) {
                log.warn("pressure tick failed", e);
            }
        }, tick, tick, TimeUnit.SECONDS);
        log.info("taskmesh pressure engine on node {}: channels {}, block {} s, {} slowest readings kept", nodeId,
                settings.channels(), settings.blockSeconds(), settings.slowestKept());
    }

    @Override
    public synchronized void close() {
        if (timer != null) {
            timer.shutdownNow();
            timer = null;
        }
    }

    // ------------------------------------------------------------------ readings

    /**
     * The engine as the tasks' sink. Not a {@link PressureSink} itself, so the bean does not clash with
     * an application's own sink.
     */
    public PressureSink sink() {
        return new PressureSink() {
            @Override
            public void record(TaskRef task, int channel, String partitionKey, PressureKind kind, int value) {
                PressureEngine.this.record(task, channel, partitionKey, kind, value, -1);
            }

            @Override
            public void record(TaskRef task, int channel, String partitionKey, PressureKind kind, int value, long bytes) {
                PressureEngine.this.record(task, channel, partitionKey, kind, value, bytes);
            }
        };
    }

    public void record(TaskRef task, int channel, String partitionKey, PressureKind kind, int value) {
        record(task, channel, partitionKey, kind, value, -1);
    }

    /** One reading; {@code bytes} the size it moved, negative when unknown (2026-12-05). */
    public void record(TaskRef task, int channel, String partitionKey, PressureKind kind, int value, long bytes) {
        PressureSettings.Channel ch = settings.channels().get(channel);
        if (ch == null) {
            if (warnedChannels.add(channel)) {
                log.warn("pressure channel {} is not configured (taskmesh.pressure.channels): its readings are dropped",
                        channel);
            }
            return;
        }
        String key = ch.scope() == PressureSettings.Scope.NODE ? NODE_KEY : partitionKey;
        if (key == null) {
            return;
        }
        Cell c = cell(channel, key, ch.scope());
        long now = clock.getAsLong();
        synchronized (c) {
            PressureBand band = band(c);
            PressureTracker.Block b = c.tracker.record(kind, value, bytes, floor(band), now);
            if (b != null) {
                onBlock(c, b, band, now);
            }
        }
    }

    private Cell cell(int channel, String key, PressureSettings.Scope scope) {
        return cells.computeIfAbsent(channel, k -> new ConcurrentHashMap<>())
                .computeIfAbsent(key, k -> new Cell(channel, key, scope));
    }

    private PressureBand band(Cell c) {
        PressureBand own = null;
        try {
            own = bands.band(c.channel, c.scope == PressureSettings.Scope.NODE ? null : c.key);
        } catch (RuntimeException e) {
            log.debug("PressureBands failed for {}/{}; using the configured band", c.channel, c.key, e);
        }
        return own != null ? own : settings.channels().get(c.channel).band();
    }

    private int floor(PressureBand band) {
        return (int) Math.min(Integer.MAX_VALUE, (long) settings.failureFloorFactor() * band.high());
    }

    private boolean failing(PressureTracker.Block b) {
        return b.failures() > 0 && b.failures() >= settings.failingShare() * b.readings();
    }

    private Set<String> heldNow() {
        try {
            Set<String> h = held.get();
            return h == null ? Set.of() : h;
        } catch (RuntimeException e) {
            return Set.of();
        }
    }

    /** A block closed: the model decides, and the step is applied now. Caller holds the cell. */
    private void onBlock(Cell c, PressureTracker.Block b, PressureBand band, long now) {
        // observed only: nothing below reads it. Fetches in flight over the block = readings per second x body (in s),
        // this node's, times the application's scale to every node on the partition (1: this node is the only one)
        double secs = c.lastBlockNanos == 0 ? Double.NaN : (b.closedNanos() - c.lastBlockNanos) / 1e9;
        c.lastBlockNanos = b.closedNanos();
        double own = secs > 0 ? b.readings() / secs * b.mean() / 1000 : Double.NaN;
        c.usage.add(new UsageModeDetector.Block(b.closedNanos(), b.mean(), b.p95(), b.tail(), b.readings(), secs,
                own * inFlightScale(c)), band);
        if (c.scope == PressureSettings.Scope.PARTITION && heldNow().contains(c.key)) {
            c.state = "HELD";
            return;
        }
        double cap = floor(band);
        boolean partition = c.scope == PressureSettings.Scope.PARTITION;
        double smoothed = c.tracker.smoothed(now, validNanos(), cap);
        boolean failing = failing(b);
        c.state = "FRESH";
        c.staleLowApplied = false;
        int step = model.step(c.modelKey(),
                new PressureView(Math.min(b.mean(), cap), smoothed, band, failing, b.sequence(), b.tail(),
                        partition ? lane.saturated(c.key) : true, partition ? lane.growthRoom(c.key) : Integer.MAX_VALUE,
                        c.usage.mode()),
                current(c));
        String rule = step == 0 ? null : model.rule(c.modelKey());
        c.lastTail = b.tail();
        int before = current(c);
        apply(c, step, failing ? "failing" : rule != null ? rule : step < 0 ? "cut" : "grow", now, b.mean(), smoothed, band);
        if (step > 0 && partition && current(c) == before) {
            model.refused(c.modelKey());     // the lane did not grant it: not a step
            c.steps.merge("refused", 1, Integer::sum);
        }
    }

    private int current(Cell c) {
        if (c.scope == PressureSettings.Scope.PARTITION) {
            return lane.allotment(c.key);
        }
        int pool = lane.currentPool();
        return ceiling == Integer.MAX_VALUE ? pool : Math.min(ceiling, Math.max(pool, 1));
    }

    private void apply(Cell c, int step, String reason, long now, double newest, double smoothed, PressureBand band) {
        if (step == 0) {
            return;
        }
        int before = current(c);
        if (c.scope == PressureSettings.Scope.PARTITION) {
            lane.stepAllotment(c.key, step);
        } else {
            if (step > 0 && ceiling == Integer.MAX_VALUE) {
                return;     // no ceiling to lift
            }
            int next = Math.max(Math.max(1, lane.minAllotment()), before + step);
            ceiling = next >= lane.maxPool() ? Integer.MAX_VALUE : next;
            lane.setCeiling(ceiling);
        }
        c.lastStep = step;
        c.lastReason = reason;
        c.lastStepNanos = now;
        c.steps.merge(reason, 1, Integer::sum);
        log.trace("pressure {}/{} {} {} {} -> {} (body {}, tail {}, smoothed {}, band {})", c.channel, c.key, reason,
                c.scope == PressureSettings.Scope.NODE ? "ceiling" : "allotment", before,
                c.scope == PressureSettings.Scope.NODE ? (ceiling == Integer.MAX_VALUE ? "none" : String.valueOf(ceiling))
                        : String.valueOf(lane.allotment(c.key)),
                Math.round(newest), Double.isNaN(c.lastTail) ? "-" : String.valueOf(Math.round(c.lastTail)),
                Double.isNaN(smoothed) ? "-" : String.valueOf(Math.round(smoothed)), band);
    }

    /** A cut as if failing at the cap: silence, or a restart on readings that last showed trouble. */
    private void failCut(Cell c, PressureBand band, String reason, long now) {
        int cap = floor(band);
        int step = model.step(c.modelKey(), new PressureView(cap, Double.NaN, band, true, 0), current(c));
        apply(c, step, reason, now, cap, Double.NaN, band);
    }

    private long validNanos() {
        return TimeUnit.SECONDS.toNanos(settings.validSeconds());
    }

    // ------------------------------------------------------------------ the timer

    /** One tick: aged blocks close and decide, the time rules run, then the lane's cycle. */
    public void tick(long now) {
        Set<String> heldSet = heldNow();
        // a block is due half a tick early: its first reading lands just after a tick, and it must not wait a whole
        // extra tick (5 s blocks on a 5 s tick would otherwise often run 10 s)
        long blockNanos = Math.max(TimeUnit.MILLISECONDS.toNanos(500), TimeUnit.SECONDS.toNanos(Math.max(1, settings.blockSeconds()))
                - TimeUnit.SECONDS.toNanos(Math.max(1, settings.tickSeconds())) / 2);
        for (Map<String, Cell> channel : cells.values()) {
            for (Cell c : channel.values()) {
                synchronized (c) {
                    PressureBand band = band(c);
                    PressureTracker.Block b = c.tracker.closeIfAged(now, blockNanos, settings.minBlockReadings());
                    if (b != null) {
                        onBlock(c, b, band, now);
                    }
                    if (c.scope == PressureSettings.Scope.PARTITION) {
                        partitionRules(c, band, heldSet, now);
                    } else {
                        nodeRules(c, band, now);
                    }
                }
            }
        }
        lane.cycle();
    }

    private void partitionRules(Cell c, PressureBand band, Set<String> heldSet, long now) {
        if (heldSet.contains(c.key)) {
            c.lastHeldNanos = now;
            c.state = "HELD";
            return;
        }
        int running = lane.active(c.key);
        long last = c.tracker.lastReadingNanos();
        long silentNanos = TimeUnit.SECONDS.toNanos(settings.silentSeconds());
        if (running == 0 && last > 0 && now - last > TimeUnit.MINUTES.toNanos(settings.fadeMinutes())) {
            c.tracker.forget();
            model.forget(c.modelKey());
            c.state = "FADED";
            return;
        }
        boolean recent = last > 0 && now - last <= silentNanos;
        long quietFrom = Math.max(last, c.lastHeldNanos);
        boolean silent = running > 0 && quietFrom > 0 && now - quietFrom > silentNanos;
        PressureTracker.Block latest = c.tracker.latestBlock();
        if (latest == null) {
            c.state = silent ? "SILENT" : running > 0 || recent ? "UNMEASURED" : "NEW";
            if (silent) {
                failCut(c, band, "silent", now);
            }
            return;
        }
        if (c.tracker.validBlocks(now, validNanos()).isEmpty()) {
            if (silent) {
                c.state = "SILENT";
                failCut(c, band, "silent", now);
            } else if (running > 0 || recent) {
                if (!c.staleLowApplied && (latest.mean() > band.high() || failing(latest))) {
                    c.staleLowApplied = true;
                    c.state = "STALE_LOW";
                    failCut(c, band, "stale-low", now);
                } else if (!c.staleLowApplied) {
                    c.state = "UNMEASURED";
                }
            } else {
                c.state = "IDLE";
            }
            return;
        }
        if (!recent) {
            if (running == 0) {
                c.state = "IDLE";
            } else if (silent) {
                c.state = "SILENT";
                failCut(c, band, "silent", now);
            }
        }
    }

    private void nodeRules(Cell c, PressureBand band, long now) {
        long last = c.tracker.lastReadingNanos();
        boolean silent = lane.activeTotal() > 0 && last > 0
                && now - last > TimeUnit.SECONDS.toNanos(settings.silentSeconds());
        if (silent) {
            c.state = "SILENT";
            failCut(c, band, "silent", now);
        } else if (last > 0 && now - last <= TimeUnit.SECONDS.toNanos(settings.silentSeconds())) {
            c.state = "FRESH";
        } else if (last > 0) {
            c.state = "IDLE";
        }
    }

    // ------------------------------------------------------------------ diagnostics

    /** The ceiling the node channel set ({@link Integer#MAX_VALUE}: none). */
    public int ceiling() {
        return ceiling;
    }

    /** Every channel and partition: readings, decisions, state. */
    public List<PressureSnapshot> snapshot() {
        long now = clock.getAsLong();
        Set<String> heldSet = heldNow();
        List<PressureSnapshot> out = new ArrayList<>();
        for (Map<String, Cell> channel : cells.values()) {
            for (Cell c : channel.values()) {
                synchronized (c) {
                    PressureBand band = band(c);
                    PressureTracker.Block b = c.tracker.latestBlock();
                    boolean node = c.scope == PressureSettings.Scope.NODE;
                    double lastShare = model.lastShare(c.modelKey());
                    out.add(new PressureSnapshot(c.channel, c.key, c.scope.name(),
                            !node && heldSet.contains(c.key) ? "HELD" : c.state, band.low(), band.high(), model.target(band),
                            b == null ? Double.NaN : b.mean(), c.tracker.smoothed(now, validNanos(), floor(band)),
                            b == null ? 0 : b.failureShare(), b == null ? 0 : b.errors(), c.tracker.totalReadings(),
                            c.tracker.closedCount(), c.tracker.openReadings(),
                            c.tracker.lastReadingNanos() == 0 ? -1 : (now - c.tracker.lastReadingNanos()) / 1_000_000,
                            node ? (ceiling == Integer.MAX_VALUE ? -1 : ceiling) : lane.allotment(c.key),
                            node ? lane.activeTotal() : lane.active(c.key), lane.currentPool(), c.lastStep, c.lastReason,
                            c.lastStepNanos == 0 ? -1 : (now - c.lastStepNanos) / 1_000_000, lastShare,
                            b == null ? Double.NaN : b.tail(), b == null ? Double.NaN : b.p95(),
                            b == null ? Double.NaN : b.rawMean(), java.util.Map.copyOf(c.steps),
                            b == null ? Double.NaN : b.kb(), b == null ? Double.NaN : b.msPerKb(),
                            b == null ? 0 : b.sizeAdj(), c.usage.mode().name(), c.usage.score(),
                            members(c.usage)));
                }
            }
        }
        out.sort(Comparator.comparingInt(PressureSnapshot::channel).thenComparing(PressureSnapshot::partitionKey));
        return out;
    }
}

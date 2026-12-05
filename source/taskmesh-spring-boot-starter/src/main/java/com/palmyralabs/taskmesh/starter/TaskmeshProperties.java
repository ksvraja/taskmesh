package com.palmyralabs.taskmesh.starter;

import com.palmyralabs.taskmesh.api.Jitter;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Generic taskmesh configuration — {@code taskmesh.*} — consumed by
 * {@link TaskmeshEngineAutoConfiguration} and available for manual use with
 * {@link TaskmeshProfileBuilder}. Not task-type/consumer specific (moved
 * out of the migration toolkit's own {@code TaskmeshMigrationProperties},
 * D29-successor decision — see decisions.md).
 */
@Getter
@Setter
@ConfigurationProperties(prefix = "taskmesh")
public class TaskmeshProperties {

    /** Selects implementation classes (ClaimStrategy/HeartbeatStrategy/HistoryWriter) — see {@link WorkloadProfile}. */
    private WorkloadProfile profile = WorkloadProfile.HIGH_VOLUME;

    private long leaseSeconds = 300;

    /**
     * Minimum seconds between lease renewals of one running task (checkpoints in
     * between skip the renewal). -1 (default) = half of {@link #leaseSeconds}, the
     * documented half-time renewal; 0 = renew on every checkpoint. Must be below
     * {@link #leaseSeconds} — see {@link #renewIntervalMillis()}.
     */
    private long renewIntervalSeconds = -1;

    /** The effective renewal interval, validated against the lease. */
    public long renewIntervalMillis() {
        long seconds = renewIntervalSeconds < 0 ? leaseSeconds / 2 : renewIntervalSeconds;
        if (seconds >= leaseSeconds) {
            throw new IllegalStateException("taskmesh.renew-interval-seconds (" + seconds
                    + ") must be below taskmesh.lease-seconds (" + leaseSeconds
                    + "), or a running task would let its own lease expire");
        }
        return seconds * 1000L;
    }
    private long reclaimSeconds = 60;
    private long affinitySeconds = 150;
    private long claimTimeoutSeconds = 300;
    /** How long a freshly enqueued QUEUED row stays reserved to the enqueuing node before another node may steal it. */
    private long reservationSeconds = 60;
    /**
     * How long a graceful stop waits for running tasks to yield (2026-12-02). The process
     * manager's stop timeout (podman/docker {@code stop -t}, systemd {@code TimeoutStopSec})
     * must exceed it.
     */
    private int shutdownWaitSeconds = 60;
    private int maxRetries = 10;
    private long backoffBaseMinutes = 2;
    private long backoffCapMinutes = 60;
    private Jitter backoffJitter = Jitter.NONE;

    private int workerPoolSize = 8;

    /**
     * Core pool size the worker pool starts at, before any runtime
     * {@code adjustPoolSize} call — see {@code SchedulingConfig.initialPoolSize}.
     * Defaults to 2 here (unlike the engine-level default of 0/"start at
     * ceiling"): a Spring Boot consumer of this starter is expected to pair
     * this with a backpressure policy that grows the pool as real load and
     * latency justify it, rather than every node prestarting its full
     * ceiling on day one regardless of whether there is any work yet.
     * Bounded to {@code [1, workerPoolSize]}.
     */
    private int initialPoolSize = 2;

    private int batchSize = 500;
    private int queryIntervalSeconds = 10;

    /**
     * Depth of the in-memory execution queue, including the fixed 5-slot priority lane —
     * so the regular lane is this minus 5, and that is what caps one poller cycle
     * ({@code min(regularRemainingCapacity, batchSize)}), making {@link #batchSize}'s
     * default of 500 unreachable until this is raised past it.
     *
     * <p>Size it to cover a full poll interval of work, or workers idle waiting for the
     * next cycle — the same rate x interval rule the in-flight watermarks use:
     *
     * <pre>
     *   queueCapacity &gt;= workerPoolSize * (queryIntervalSeconds / secondsPerExecution)
     * </pre>
     *
     * At 8 workers, a 10s interval and ~113ms per execution that is ~708, against the
     * default 100 — which is why a deployment leaving {@code queryIntervalSeconds} at its
     * default spends most of every cycle with idle workers. Lower the interval, raise this,
     * or both.
     */
    private int queueCapacity = 100;

    /**
     * Derive the poll cadence from the observed drain rate instead of the fixed
     * {@link #queryIntervalSeconds} timer. See SchedulingConfig#adaptivePolling: a fixed
     * interval has to be sized against workerPoolSize/perExecutionTime, which is workload
     * dependent and unknowable up front. {@link #queryIntervalSeconds} still acts as the
     * ceiling on the adaptive cadence.
     */
    private boolean adaptivePolling = true;

    /** Floor on the adaptive poll cadence, in milliseconds. */
    private long pollMinMillis = 50;

    /** Ceiling on the adaptive poll cadence. 0 means "use queryIntervalSeconds". */
    private long pollMaxMillis = 0;

    /**
     * How hot {@code tm_in_flight} rows are created relative to the cold
     * {@code tm_task} row — see {@link BacklogPromotion}. Only taskmesh-max
     * offers a choice; taskmesh-simple/-pro create the pair eagerly inside
     * {@code enqueue()} itself and ignore this.
     */
    private BacklogPromotion backlogPromotion = BacklogPromotion.EAGER;

    /**
     * In-memory queue and poller ({@link QueueMode}, 2026-12-03). {@code PARTITIONED} is honoured by
     * taskmesh-max only; with it the worker pool follows the partitions' allotments, which taskmesh
     * steers from the tasks' pressure readings ({@link Pressure}). Unset, taskmesh-max runs {@code PARTITIONED}
     * (2026-12-05, its auto-configuration sets it); the other tiers always run {@code FIFO}.
     */
    private QueueMode queueMode = QueueMode.FIFO;

    /** {@code PARTITIONED} queue settings ({@code taskmesh.partition.*}). */
    private Partition partition = new Partition();

    /** Settings of the {@code PARTITIONED} queue (2026-12-03). */
    @Getter
    @Setter
    public static class Partition {
        /**
         * The fewest threads a partition's allotment shrinks to, and the least it starts with. At one
         * thread a partition yields too few latency samples to show its own recovery (bench FAILREC,
         * 2026-12-03); higher values recover faster but leave a struggling source more load.
         */
        private int minAllotment = 2;

        /**
         * A partition's allotment when first seen, and after every restart (2026-12-03: 4, above the
         * floor — a source serves far more than 4 calls at once, and the ramp from 2 cost ~10 s per
         * grow step). Never below {@link #minAllotment}.
         */
        private int initialAllotment = 4;
    }

    /** Pressure regulation of the {@code PARTITIONED} queue ({@code taskmesh.pressure.*}, 2026-12-04). */
    private Pressure pressure = new Pressure();

    /**
     * Tasks report {@code int} readings per channel ({@code TaskContext.pressure(n)}); taskmesh-max keeps
     * each channel inside its band by stepping partition allotments (scope {@code PARTITION}) or the
     * node's pool ceiling (scope {@code NODE}). Readings on an undeclared channel are dropped.
     */
    @Getter
    @Setter
    public static class Pressure {
        /** The slowest readings of a block kept for its trim, tail and p95 (2026-12-05; exact while its slowest 5% fit). */
        private int slowestKept = 256;
        /** A block closes on the timer once this old, with at least {@link #minBlockReadings} (by time only). */
        private int blockSeconds = 5;
        private int minBlockReadings = 8;
        /** Blocks kept for the smoothed value. */
        private int blocksKept = 24;
        /** Weight of the newest block in the smoothed value. */
        private double alpha = 0.3;
        /** A block counts this long; after it, the partition restarts as if unmeasured. */
        private int validSeconds = 180;
        /** Running with no reading for this long: treated as failing. */
        private int silentSeconds = 30;
        /** Idle this long: forgotten (back to the initial allotment). */
        private int fadeMinutes = 15;
        /** A block with at least this share of failures is failing: cut at once in proportion. */
        private double failingShare = 0.10;
        /** A failure counts as at least this many times the band's high. */
        private int failureFloorFactor = 4;
        /** The timer: aged blocks, time rules, the pool. */
        private int tickSeconds = 1;
        /** The step model's numbers (the curved model, the only one since 2026-12-05). */
        private Curved curved = new Curved();
        /**
         * Declared channels. Default: {@code 1} per partition, band {@code 250-450}; {@code 2} node-wide,
         * band {@code 100-250}. Declaring any channel replaces the defaults.
         */
        private java.util.Map<Integer, Channel> channels = defaultChannels();

        private static java.util.Map<Integer, Channel> defaultChannels() {
            java.util.Map<Integer, Channel> m = new java.util.TreeMap<>();
            m.put(1, new Channel("PARTITION", "250-450"));
            m.put(2, new Channel("NODE", "100-250"));
            return m;
        }
    }

    /**
     * The curved model (the only one since 2026-12-05). Its tuned numbers are a code default
     * ({@code CurvedPressureModel.TUNED}); {@code spec} lays option keys over them, e.g. {@code s2.growN=6,umGrow=0.5:0.75:1}
     * (blank: the tuned model). Keys as in {@code CurvedPressureModel.Settings.parse}; {@code s2.}-prefixed keys apply from R up.
     */
    @Getter
    @Setter
    public static class Curved {
        private String spec = "";
    }

    @Getter
    @Setter
    public static class Channel {
        /** {@code PARTITION} or {@code NODE}. */
        private String scope = "PARTITION";
        /** {@code low-high}, e.g. {@code 250-450}; the application's {@code PressureBands} may override it per partition. */
        private String band;
        /** Correct each block's latency for its document-size mix (2026-12-05). */
        private boolean sizeNorm;
        /** The usage-mode detector's spec, e.g. {@code kind=cussr,l0=42.5} (empty: defaults). */
        private String usage;

        public Channel() {
        }

        public Channel(String scope, String band) {
            this.scope = scope;
            this.band = band;
        }
    }

    /**
     * {@code THROTTLED} promotion only — top {@code tm_in_flight} back up once it
     * falls below this, and stop at {@link #inFlightHighWatermark}. The gap between
     * the two is hysteresis: it stops a busy queue being re-topped by a handful of
     * rows on every cycle.
     *
     * <h4>Sizing these — they are not free parameters</h4>
     * A refill leaves the level at {@code high}, and the next promotion cycle is up
     * to {@link #backlogIntervalSeconds} ({@code T}) away. So for a node draining
     * {@code R} tasks/second:
     *
     * <pre>
     *   inFlightLowWatermark  &gt;= R * T        // trigger with a full interval still in hand
     *   inFlightHighWatermark &gt;= low + R * T  // a refill adds an interval's worth
     *   backlogBatchSize      &gt;= high - low   // ...and one cycle can actually deliver it
     * </pre>
     *
     * Undersize the low mark and the window empties before the next cycle can refill
     * it: workers idle against a backlog of millions, and the queue's throughput
     * collapses to {@code (high - low) / T} regardless of how many workers are
     * configured. That failure is silent — nothing errors, the drain is just slow.
     *
     * <p>The defaults below assume {@code R = 300} tasks/second and {@code T = 5s}:
     * {@code 300 * 5 = 1500} low, {@code 3000} high, {@code 1500} batch. Measure your
     * own {@code R} and re-derive; these numbers are a worked example, not a
     * universal default.
     */
    private int inFlightLowWatermark = 1500;
    private int inFlightHighWatermark = 3000;

    /**
     * Rows promoted per task type per cycle — the cap on one promotion transaction.
     * Must cover {@code inFlightHighWatermark - inFlightLowWatermark} or a refill
     * takes several cycles and the watermark sizing above stops holding.
     */
    /**
     * Re-derive the in-flight window every promotion cycle from what the node is actually
     * consuming, instead of holding {@link #inFlightLowWatermark}/{@link #inFlightHighWatermark}
     * fixed. When on, those two become the floor and ceiling of the derived window rather than the
     * window itself, and seed it until two consumption samples exist. THROTTLED promotion only.
     */
    private boolean adaptiveInFlightWindow = true;

    private int backlogBatchSize = 1500;
    private int backlogIntervalSeconds = 5;

    /** BATCH profile only ({@code ExplicitHeartbeatStrategy}) — gap since the last checkpoint before an incident is opened. */
    private long missedHeartbeatMinutes = 10;

    /** Blank (default) falls back to taskmesh's DefaultNodeInfoProvider (hostname+PID). */
    private String nodeId = "";

    /**
     * Per-instance participation switch — one of three independent layers of
     * taskmesh control (the other two are per-node dynamic pause/resume and
     * the cluster-wide {@code tm_control_flag}, both read at runtime via
     * {@code PauseController}; this one is read once, at startup). When
     * {@code false}, the {@code TaskMeshEngine} bean is still built and
     * wired — {@code enqueue}/{@code execute}/{@code pause}/{@code rerun} all
     * still work — but {@code engine.start()} is never called, so this node's
     * feeder, claim loop and worker pool never run. It will not poll, claim,
     * or execute any task, including ones enqueued from this same JVM.
     *
     * <p>Exists for developers pointing at a shared database: without it,
     * every node with the app running competes to claim and execute every
     * other node's queued work. Set {@code taskmesh.enabled: false} in
     * {@code application.yml} (or a profile) on any node that should observe
     * or enqueue but never execute. Renamed from {@code auto-start} —
     * "enabled" reads correctly next to the two other control layers, and
     * "auto-start" implied a boot-time nicety rather than a hard participation
     * gate.
     */
    private boolean enabled = true;
}

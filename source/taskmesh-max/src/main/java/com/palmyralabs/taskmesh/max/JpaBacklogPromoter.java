package com.palmyralabs.taskmesh.max;

import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

import com.palmyralabs.taskmesh.api.BacklogPromoter;
import com.palmyralabs.taskmesh.api.PartitionHoldFilter;
import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.api.TaskRef;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Throttled {@link BacklogPromoter}: moves backlog from {@code tm_task} into this node's
 * {@code tm_in_flight} window in bounded passes ({@link #onEnqueue} is a no-op).
 *
 * <p>Every 2 s tick ({@link #promote}):
 * <ol>
 * <li><b>Measure</b> this node's claimable rows per partition — the poller's own eligibility, so a
 *     row in backoff or reserved to another node does not count — and close a tick of the
 *     per-partition drain rates ({@link PartitionDrainRates}).</li>
 * <li><b>Size</b> the window from consumption ({@link InFlightWindow}: low ~10 s, high ~40 s of
 *     work) and each partition's share of it ({@link PromotionTargets}: its own drain over the high
 *     horizon). Rows beyond a partition's share do not count, so a slow partition's stock cannot
 *     hold the node full.</li>
 * <li><b>Promote</b> only below the low mark: a {@link PromotionPass} — oldest first, in runs of at
 *     most one commit chunk, skipping full or held partitions.</li>
 * </ol>
 * The window bounds available work, not the table: rows in backoff and other nodes' reservations
 * sit on top of it. Nodes are not coordinated; each owns the rows it promotes (reserved to it), and
 * the per-chunk {@code promoted_at} stamp makes two nodes reaching the same rows harmless.
 * Design and history: {@code docs/planning/task-execution.md}, "Throttled promotion".
 */
@Slf4j
public class JpaBacklogPromoter implements BacklogPromoter {

    private final TmTaskRepository taskRepository;
    private final TmInFlightRepository inFlightRepository;
    private final TransactionTemplate transactionTemplate;
    /** Measures the window and owns the per-partition drain rates (it sees every claim). */
    private final PartitionedTaskLedger taskLedger;
    /** A partition's target horizon when the window is fixed (no adaptive window): 40 s. */
    static final double DEFAULT_HORIZON_SECONDS = InFlightWindow.LOW_HORIZON_SECONDS * InFlightWindow.HIGH_FACTOR;
    /** Top back up only once the counted level has fallen below this. */
    private final int lowWatermark;
    /** Never promote past this level. */
    private final int highWatermark;
    /** When non-null the window follows observed consumption; the watermarks are its floor and ceiling. */
    private final InFlightWindow window;
    private final PromotionChunkWriter writer;
    private final PromotionPass pass;
    /** Partitions whose backlog is held back (e.g. a paused Division). */
    private volatile PartitionHoldFilter holdFilter = PartitionHoldFilter.NONE;
    /** Weights: the running caps behind each partition's floor, and run 7's split. */
    private volatile PartitionWeights partitionWeights = PartitionWeights.NONE;

    /**
     * @throws IllegalArgumentException if the watermarks are not a usable window — a zero or
     *         negative low mark would never promote, an inverted pair would promote a negative deficit.
     */
    public JpaBacklogPromoter(TmTaskRepository taskRepository, TmInFlightRepository inFlightRepository,
                               TransactionTemplate transactionTemplate, PartitionedTaskLedger taskLedger, String nodeId,
                               int lowWatermark, int highWatermark) {
        this(taskRepository, inFlightRepository, transactionTemplate, taskLedger, nodeId,
                lowWatermark, highWatermark, false, 5, 95);
    }

    /**
     * @param adaptiveWindow when true the window is re-derived every cycle from observed
     *                       consumption ({@link InFlightWindow})
     * @param promotionIntervalSeconds the promoter's own schedule, which turns a rate into rows per cycle
     */
    public JpaBacklogPromoter(TmTaskRepository taskRepository, TmInFlightRepository inFlightRepository,
                               TransactionTemplate transactionTemplate, PartitionedTaskLedger taskLedger, String nodeId,
                               int lowWatermark, int highWatermark,
                               boolean adaptiveWindow, long promotionIntervalSeconds, int regularQueueCapacity) {
        if (lowWatermark <= 0) {
            throw new IllegalArgumentException("lowWatermark must be positive, was " + lowWatermark);
        }
        if (highWatermark < lowWatermark) {
            throw new IllegalArgumentException(
                    "highWatermark (" + highWatermark + ") must be >= lowWatermark (" + lowWatermark + ")");
        }
        this.taskRepository = taskRepository;
        this.inFlightRepository = inFlightRepository;
        this.transactionTemplate = transactionTemplate;
        this.taskLedger = Objects.requireNonNull(taskLedger, "taskLedger is required to measure the in-flight window");
        this.lowWatermark = lowWatermark;
        this.highWatermark = highWatermark;
        this.window = adaptiveWindow ? new InFlightWindow(promotionIntervalSeconds, regularQueueCapacity, nodeId) : null;
        this.writer = new PromotionChunkWriter(taskRepository, inFlightRepository, nodeId, window);
        this.pass = new PromotionPass(taskRepository, transactionTemplate, writer);
    }

    /** Installs the consumer's partition weights; null restores {@code NONE}. */
    public void setPartitionWeights(PartitionWeights partitionWeights) {
        this.partitionWeights = partitionWeights == null ? PartitionWeights.NONE : partitionWeights;
    }

    /** Installs the consumer's {@link PartitionHoldFilter}; null restores {@link PartitionHoldFilter#NONE}. */
    public void setPartitionHoldFilter(PartitionHoldFilter holdFilter) {
        this.holdFilter = holdFilter == null ? PartitionHoldFilter.NONE : holdFilter;
    }

    @Override
    public void onEnqueue(TaskRef taskRef, String nodeId) {
        // no-op: hot rows are created later, in bounded passes, by promote().
    }

    /**
     * Promotes this one task now, outside the window (an operator's priority run): the same stamp
     * and insert as a pass, in the caller's transaction, so the cold and hot rows commit together.
     * Already promoted: stamps nothing and does nothing.
     */
    @Override
    public void onPriorityEnqueue(TaskRef taskRef, String nodeId) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        Set<String> partitionKeys = Set.of(taskRef.partitionKey());
        List<String> ids = List.of(taskRef.taskId());
        if (taskRepository.stampPromoted(taskRef.taskType(), partitionKeys, ids, now) == 0) {
            return;
        }
        int inserted = inFlightRepository.insertPromotedSlice(taskRef.taskType(), partitionKeys, ids, now, nodeId,
                TmTaskEntities.UNBOUNDED_MAX_RETRIES);
        if (window != null) {
            window.promoted(inserted);
        }
        log.debug("Priority-promoted {} for node {}", taskRef, nodeId);
    }

    /**
     * One tick (2026-12-02): measure this node's claimable rows per partition, close the drain-rate
     * tick, and — when the rows that count fall below the low mark — run a {@link PromotionPass}.
     */
    @Override
    public int promote(String taskType, Instant rawNow, int limit) {
        // Asked before any transaction opens: a filter that reads the database must not need a
        // second pooled connection. A failure skips this cycle rather than promoting held work.
        Set<String> held;
        try {
            PartitionHoldFilter filter = holdFilter;
            held = filter.hasExclusions(taskType) ? filter.excludedPartitionKeys(taskType) : Set.of();
        } catch (RuntimeException e) {
            log.warn("PartitionHoldFilter failed for {}; skipping this promotion cycle", taskType, e);
            return 0;
        }
        // Microseconds: promoted_at is TIMESTAMP(6) and doubles as each chunk's marker.
        Instant now = rawNow.truncatedTo(ChronoUnit.MICROS);
        Map<String, Long> inFlight = transactionTemplate.execute(status -> taskLedger.countClaimableByPartition(now));
        if (inFlight == null) {
            return 0;
        }
        long raw = inFlight.values().stream().mapToLong(Long::longValue).sum();
        int low = lowWatermark;
        int high = highWatermark;
        if (window != null) {
            window.observe(raw, System.nanoTime());
            low = window.low();
            high = window.high();
        }
        taskLedger.drainRates().tick(System.nanoTime(), inFlight.keySet());
        PartitionWeights weights = partitionWeights;
        double horizon = window != null ? window.highSeconds() : DEFAULT_HORIZON_SECONDS;
        PromotionTargets targets = new PromotionTargets(taskType, inFlight, taskLedger.drainRates(), horizon, weights,
                held == null ? Set.of() : held);
        if (targets.counted() >= low) {
            return 0;
        }
        try {
            return pass.run(taskType, targets, high, limit, weights, now,
                    () -> transactionTemplate.execute(status -> taskLedger.countClaimableByPartition(now)));
        } catch (DataIntegrityViolationException lostRace) {
            // A peer inserted the same rows in the same instant: its rows stand. Swallowed because
            // promote() runs on a scheduler, where an escaping exception cancels every future run.
            log.debug("Promotion of {} lost the race with a peer node; the winner's rows stand", taskType, lostRace);
            return 0;
        }
    }
}

package com.palmyralabs.taskmesh.max;

import com.palmyralabs.taskmesh.max.entity.TaskId;
import com.palmyralabs.taskmesh.max.entity.TmInFlightEntity;
import com.palmyralabs.taskmesh.max.entity.TmTaskEntity;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

import com.palmyralabs.taskmesh.api.BacklogPromoter;
import com.palmyralabs.taskmesh.api.PartitionHoldFilter;
import com.palmyralabs.taskmesh.api.TaskRef;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Throttled {@link BacklogPromoter} — {@link #onEnqueue} is a no-op (this
 * tier's {@code enqueue()} only ever writes {@code tm_task}), so a large
 * batch enqueued at once leaves {@code tm_in_flight} untouched until
 * {@link #promote} — called periodically by the engine, per {@code
 * taskType} — creates hot rows for the oldest still-backlogged tasks.
 *
 * <h4>The in-flight window</h4>
 * Promotion regulates to a <b>level</b>, not to a rate: each cycle measures how
 * much claimable work this node currently has and tops it back up towards
 * {@code highWatermark}, but only once it has fallen below {@code lowWatermark}
 * — plain hysteresis, so a busy queue is not re-topped by a handful of rows every
 * few seconds, and each promotion transaction does enough work to be worth its
 * round trip.
 *
 * <p>A rate-only throttle (promote N per cycle unconditionally, never looking at
 * the level) does <em>not</em> bound anything: if the drain rate falls below the
 * promotion rate, {@code tm_in_flight} still grows without limit, just more
 * slowly than the enqueue rate did. Reading the level is what makes the bound real.
 *
 * <h4>What "the level" means — claimable work, not a row count</h4>
 * The measurement is {@link PartitionedTaskLedger#countClaimable}: an unpaginated
 * {@code COUNT} carrying {@code findClaimable}'s eligibility exactly — <b>what the
 * poller would actually pick up</b>. A plain {@code COUNT(*)} over
 * {@code tm_in_flight} would be the wrong number in two ways:
 *
 * <ul>
 *   <li>A row inside its {@code next_retry_at} backoff is <em>not</em> work
 *       anyone can pick up. Counting it lets a queue full of backing-off retries
 *       read as a full window while every worker sits idle — promotion starves
 *       exactly when the failure rate is highest.</li>
 *   <li>Claimability is <b>node-relative</b>. A row reserved to another node, or
 *       held inside its affinity window, is not this node's to claim. The four
 *       eligibility windows (reservation/reclaim/affinity/claim-timeout) decide
 *       that, and only the ledger knows them.</li>
 * </ul>
 *
 * <p>The count is across <b>every task type</b>, not the one {@code promote} was
 * called for: the window is a property of this node's capacity, and scoping it per
 * type would multiply the configured window by however many types are registered.
 * One consequence to know about — the engine calls {@code promote} once per task
 * type per cycle, so whichever type is visited first fills the shared window and
 * the rest see it already full. Over successive cycles that evens out as each type's
 * rows drain, but a single cycle is first-come, in registration order.
 *
 * <p>The consequence, stated plainly: the window bounds <b>available work</b>, not
 * table size. {@code tm_in_flight} can hold more rows than {@code highWatermark} —
 * backed-off retries and other nodes' reservations sit on top of the window. That is
 * the right trade (workers stay fed), but it means this is not a hard cap on the
 * table, and a deployment that needs one has to bound the retry budget too.
 *
 * <h4>Sizing the window against the drain rate</h4>
 * These are not free parameters. A refill leaves the level at {@code highWatermark},
 * and the next cycle is up to one promotion interval {@code T} away, so for a node
 * draining {@code R} tasks/second:
 *
 * <pre>
 *   lowWatermark  &gt;= R * T        // trigger while a full interval's work is still in hand
 *   highWatermark &gt;= low + R * T  // a refill adds an interval's worth
 *   limit         &gt;= high - low   // ...and one cycle can actually deliver it
 * </pre>
 *
 * Undersize the low mark and the window empties before the next cycle refills it:
 * every worker idles in front of a backlog of millions and throughput collapses to
 * {@code (high - low) / T}, however many workers are configured. Nothing errors —
 * the queue is simply slow — which is why {@link #promote} logs when {@code limit}
 * cannot cover the window.
 *
 * <p>The engine's {@code limit} argument still caps a single cycle: the interface
 * contract is "up to {@code limit}", and honouring it keeps one promotion
 * transaction bounded no matter how deep the deficit is.
 *
 * <p>Every node runs its own promoter and they are not coordinated, and each
 * measures its <em>own</em> claimable level. Freshly promoted rows are reserved to
 * the promoting node, so they count towards that node's window and not its peers' —
 * meaning cluster-wide {@code tm_in_flight} tends towards N x {@code highWatermark}
 * for N nodes, not {@code highWatermark}. Size the watermarks per node. No leader
 * election or advisory lock is used to prevent it: that would be the cross-node
 * coordinator the design deliberately does not have, and the per-row
 * {@code findById} guard below already means an overshoot duplicates no rows.
 */
@Slf4j
public class JpaBacklogPromoter implements BacklogPromoter {

    private final TmTaskRepository taskRepository;
    private final TmInFlightRepository inFlightRepository;
    private final TransactionTemplate transactionTemplate;
    /**
     * Measures the window. Typed as the concrete ledger, not {@link TaskLedger}, because
     * {@code countClaimable} is where the four eligibility windows live and only this tier's
     * ledger has them — putting it on the {@code -api} interface would force every tier to
     * implement a promotion concept none of them use.
     */
    private final PartitionedTaskLedger taskLedger;
    private final String nodeId;
    /** Top back up only once the claimable level has fallen below this. */
    private final int lowWatermark;
    /** Never promote past this level in one cycle. */
    private final int highWatermark;
    /**
     * When non-null, the window is derived from observed consumption each cycle and the two
     * watermarks above act only as its floor and ceiling. Null keeps them fixed.
     */
    private final InFlightWindow window;
    /** Partitions whose backlog is held back (e.g. a paused Division). NONE unless the consumer supplies one. */
    private volatile PartitionHoldFilter holdFilter = PartitionHoldFilter.NONE;
    /** Partition weights: with any supplied, each partition gets a weighted share of the window (2026-12-01). */
    private volatile com.palmyralabs.taskmesh.api.PartitionWeights partitionWeights =
            com.palmyralabs.taskmesh.api.PartitionWeights.NONE;
    /** No partition may hold more than this fraction of the window, leaving room for one that appears. */
    private volatile double maxPartitionShare = 0.8;
    /** Regular queue slots and the promotion interval: they size the per-partition floor. */
    private final int regularQueueCapacity;
    private final long promotionIntervalSeconds;
    /** Upper bound on the rows one tm_task select fetches. */
    static final int MAX_BATCH = 4096;
    /** Hard cap on tm_task selects in one promotion cycle (2026-12-01). */
    static final int MAX_TASK_QUERIES = 8;
    /** Rows stamped and inserted per committed transaction: a cycle's selection is written in these chunks. */
    static final int COMMIT_CHUNK = 512;

    /**
     * @throws IllegalArgumentException if the watermarks are not a usable window —
     *         a zero/negative low mark would promote nothing ever, and an inverted
     *         pair would promote a negative deficit, both of which present as a
     *         queue that silently stops draining.
     */
    public JpaBacklogPromoter(TmTaskRepository taskRepository, TmInFlightRepository inFlightRepository,
                               TransactionTemplate transactionTemplate, PartitionedTaskLedger taskLedger, String nodeId,
                               int lowWatermark, int highWatermark) {
        this(taskRepository, inFlightRepository, transactionTemplate, taskLedger, nodeId,
                lowWatermark, highWatermark, false, 5, 95);
    }

    /**
     * @param adaptiveWindow when true the window is re-derived every cycle from observed
     *                       consumption ({@link InFlightWindow}) and the two watermarks become its
     *                       floor and ceiling rather than the window itself
     * @param promotionIntervalSeconds the promoter's own schedule, which is what turns an observed
     *                       consumption <i>rate</i> into rows-per-cycle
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
        this.nodeId = nodeId;
        this.lowWatermark = lowWatermark;
        this.highWatermark = highWatermark;
        this.regularQueueCapacity = Math.max(1, regularQueueCapacity);
        this.promotionIntervalSeconds = Math.max(1, promotionIntervalSeconds);
        this.window = adaptiveWindow
                ? new InFlightWindow(promotionIntervalSeconds, regularQueueCapacity, nodeId)
                : null;
    }

    /** Installs the consumer's partition weights; null restores {@code NONE} (one plain query, oldest first). */
    public void setPartitionWeights(com.palmyralabs.taskmesh.api.PartitionWeights partitionWeights) {
        this.partitionWeights = partitionWeights == null ? com.palmyralabs.taskmesh.api.PartitionWeights.NONE
                : partitionWeights;
    }

    /** The most of the window one partition may hold, in (0, 1]. Default 0.8. */
    public void setMaxPartitionShare(double maxPartitionShare) {
        this.maxPartitionShare = maxPartitionShare > 0 && maxPartitionShare <= 1 ? maxPartitionShare : 0.8;
    }

    /** Installs the consumer's {@link PartitionHoldFilter}; null restores {@link PartitionHoldFilter#NONE}. */
    public void setPartitionHoldFilter(PartitionHoldFilter holdFilter) {
        this.holdFilter = holdFilter == null ? PartitionHoldFilter.NONE : holdFilter;
    }

    @Override
    public void onEnqueue(TaskRef taskRef, String nodeId) {
        // no-op — hot-row creation happens later, in bounded batches, from promote().
    }

    /**
     * Promotes this one task now, outside the window: the same two steps as a
     * {@link #promote} slice — stamp {@code promoted_at} (the one-winner gate),
     * then create the hot row reserved to {@code nodeId} — for a slice of one.
     * Runs in the caller's transaction (the engine's enqueue), so the cold and
     * hot rows commit together.
     *
     * <p>Deliberately not window-accounted: a priority task is an operator
     * action, and making it wait for the window to drain is exactly what
     * {@code executePriority} exists to avoid. One extra row over the window.
     *
     * <p>Already promoted (a re-issued priority call for a task that is
     * already hot) stamps 0 rows and does nothing.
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

    @Override
    public int promote(String taskType, Instant now, int limit) {
        // Asked here, before promoteBatch opens its transaction: a filter that reads the database
        // must not need a second pooled connection while this thread holds one. A failure
        // promotes nothing this cycle rather than everything — a held partition stays held.
        Set<String> excluded;
        try {
            PartitionHoldFilter filter = holdFilter;
            excluded = filter.hasExclusions(taskType) ? filter.excludedPartitionKeys(taskType) : Set.of();
        } catch (RuntimeException e) {
            log.warn("PartitionHoldFilter failed for {}; skipping this promotion cycle", taskType, e);
            return 0;
        }
        try {
            return promoteBatch(taskType, now, limit, excluded == null ? Set.of() : excluded);
        } catch (DataIntegrityViolationException lostRace) {
            // Every node promotes on its own timer, unsynchronised, and they all scan the same
            // oldest-unpromoted rows. The per-row findById guard cannot see a peer's uncommitted
            // insert, so two nodes reaching the same row in the same instant both INSERT and the
            // loser takes a PK violation on tm_in_flight — which poisons its whole transaction.
            //
            // Losing is not an error, exactly as in TaskLedger.enqueue's duplicate-race swallow:
            // the winner's hot rows are precisely what this call wanted to create. The rollback
            // discards this cycle's batch and the next cycle sees the rows already stamped and
            // moves on to the next slice. Swallowed here rather than left to propagate because
            // promote() runs on a scheduler, where an escaping exception cancels all future runs.
            log.debug("Promotion of {} lost the race with a peer node; the winner's rows stand", taskType, lostRace);
            return 0;
        }
    }

    private List<TmTaskEntity> fetchUnpromoted(String taskType, Set<String> excluded, int n) {
        return excluded.isEmpty()
                ? taskRepository.findUnpromoted(taskType, PageRequest.of(0, n))
                : taskRepository.findUnpromotedExcluding(taskType, excluded, PageRequest.of(0, n));
    }

    /**
     * Weighted shares of the window (2026-12-01). Each partition already in flight may hold up to
     * {@code high x min(maxShare, its weight / sum of weights)} rows, never less than a floor
     * derived from the queue ({@code regular queue / active partitions x promotion interval},
     * capped at {@code high / active}); a partition not in flight yet starts with that floor.
     * Candidates are taken oldest first into each partition's remaining room; partitions whose
     * room is used up are excluded from the next round (pruned partitions, not a new query shape).
     * A final round fills any space left ignoring shares — a slot never stays empty while there
     * is backlog — and held partitions stay excluded throughout.
     */
    List<TmTaskEntity> selectByShare(String taskType, Set<String> held, int batch, int high, Instant now,
            com.palmyralabs.taskmesh.api.PartitionWeights weights, int[] budget) {
        Map<String, Long> inFlight = taskLedger.countClaimableByPartition(taskType, now);
        int active = Math.max(1, inFlight.size());
        double sumWeights = inFlight.keySet().stream().mapToDouble(k -> weights.weight(taskType, k)).sum();
        long floorRows = Math.max(1, Math.min(high / active,
                (long) Math.ceil((double) regularQueueCapacity / active * promotionIntervalSeconds)));
        Map<String, Long> room = new HashMap<>();
        inFlight.forEach((key, count) -> {
            double share = sumWeights > 0 ? weights.weight(taskType, key) / sumWeights : 1.0;
            long cap = Math.max(floorRows, Math.round(high * Math.min(maxPartitionShare, share)));
            room.put(key, cap - count);
        });

        List<TmTaskEntity> chosen = new ArrayList<>(batch);
        Set<String> chosenIds = new HashSet<>();
        // Share rounds keep one select of the budget back for the final fill.
        while (chosen.size() < batch && budget[0] > 1) {
            Set<String> exclude = new HashSet<>(held);
            room.forEach((key, left) -> {
                if (left <= 0) {
                    exclude.add(key);
                }
            });
            int added = 0;
            budget[0]--;
            for (TmTaskEntity t : fetchUnpromoted(taskType, exclude, batch - chosen.size())) {
                long left = room.computeIfAbsent(t.getPartitionKey(), k -> floorRows);
                if (left <= 0 || chosenIds.contains(t.getTaskId())) {
                    continue;
                }
                room.put(t.getPartitionKey(), left - 1);
                chosen.add(t);
                chosenIds.add(t.getTaskId());
                added++;
            }
            if (added == 0) {
                break;
            }
        }
        if (chosen.size() < batch && budget[0] > 0) {
            budget[0]--;
            for (TmTaskEntity t : fetchUnpromoted(taskType, held, batch)) {
                if (chosen.size() >= batch) {
                    break;
                }
                if (chosenIds.add(t.getTaskId())) {
                    chosen.add(t);
                }
            }
        }
        return chosen;
    }

    private int promoteBatch(String taskType, Instant rawNow, int limit, Set<String> excluded) {
        // Truncated to microseconds because promoted_at doubles as this call's marker for
        // findPromotedAt, and the column is TIMESTAMP(6): an Instant's nanoseconds are discarded on
        // write, so the value read back would never equal the full-precision value passed in, and
        // the slice would come back empty every single time.
        Instant now = rawNow.truncatedTo(ChronoUnit.MICROS);
        // Step 1 (read only): measure the window and work out how many rows this cycle wants.
        int[] wanted = transactionTemplate.execute(status -> {
            // Measure first: the deficit, not `limit`, governs how many rows this cycle wants.
            // countClaimable applies pullPending's eligibility exactly — node-scoped and
            // backoff-gated — so a row this node cannot actually pick up right now does not count
            // towards its window. An unpaginated COUNT, not a page size: the level has to be the
            // real one, and a count capped at the window could never report an overshoot.
            long claimable = taskLedger.countClaimable(now);
            int low = lowWatermark;
            int high = highWatermark;
            if (window != null) {
                // Adaptive: size the window from what this node is actually consuming, and let the
                // configured watermarks act as floor and ceiling. See InFlightWindow.
                window.observe(claimable, System.nanoTime());
                low = window.low();
                high = window.high();
            }
            if (claimable >= low) {
                return null;   // still inside the window — nothing to do this cycle
            }
            // The fill: back up to high, and never more than the engine's limit (the BacklogPromoter
            // contract; the max tier passes no limit for THROTTLED promotion). The selects below
            // fetch it in pieces of at most MAX_BATCH rows.
            int fill = (int) Math.min(limit, high - claimable);
            return fill <= 0 ? null : new int[] { fill, high };
        });
        if (wanted == null) {
            return 0;
        }
        int target = wanted[0];
        int high = wanted[1];

        // Step 2: select up to MAX_BATCH rows at a time and write each selection in committed chunks
        // of COMMIT_CHUNK rows, one transaction each. tm_task selects are budgeted per cycle:
        // ceil(fill / MAX_BATCH) + 2, never more than MAX_TASK_QUERIES — share rounds, the final
        // fill and re-selects all draw on it. Every node selects the same oldest rows, so a peer
        // may stamp some first: a chunk that wins nothing drops the rest of its selection; one that
        // wins part keeps going; either way the next select picks up the shortfall. A selection
        // shorter than asked, with nothing lost, means the backlog is used up: the cycle ends.
        int[] budget = { Math.min(MAX_TASK_QUERIES, (int) Math.ceil((double) target / MAX_BATCH) + 2) };
        com.palmyralabs.taskmesh.api.PartitionWeights weights = partitionWeights;
        int total = 0;
        int chunkNo = 0;
        while (total < target && budget[0] > 0) {
            int need = Math.min(MAX_BATCH, target - total);
            List<TmTaskEntity> selected = transactionTemplate.execute(status -> selectCandidates(taskType, excluded,
                    need, high, now, weights, budget));
            if (selected == null || selected.isEmpty()) {
                break;
            }
            if (weights != com.palmyralabs.taskmesh.api.PartitionWeights.NONE) {
                // Every chunk a weighted mix of partitions, so the poller — which reads
                // tm_in_flight by next_retry_at — sees the mix, not one partition at a time.
                selected = WeightedInterleave.order(selected, TmTaskEntity::getTaskType, TmTaskEntity::getPartitionKey,
                        weights, false);
            }
            boolean lost = false;
            for (int from = 0; from < selected.size(); from += COMMIT_CHUNK) {
                List<TmTaskEntity> candidates = selected.subList(from, Math.min(selected.size(), from + COMMIT_CHUNK));
                // Each chunk its own timestamp (cycle time + chunk number, in microseconds): it is
                // the chunk's promoted_at marker and its rows' next_retry_at, so the poller reads the
                // window chunk by chunk, in the order written.
                Instant marker = now.plus(chunkNo++, ChronoUnit.MICROS);
                Integer written = transactionTemplate.execute(status -> writeChunk(taskType, candidates, marker));
                int won = written == null ? 0 : written;
                total += won;
                if (won < candidates.size()) {
                    lost = true;
                    if (won == 0) {
                        break;   // the whole chunk went to a peer: so did the rest of this selection
                    }
                }
            }
            if (lost) {
                log.debug("Promotion of {} lost rows to a peer node; {} of {} promoted so far", taskType, total, target);
            } else if (selected.size() < need) {
                break;   // backlog used up for now
            }
        }
        return total;
    }

    private List<TmTaskEntity> selectCandidates(String taskType, Set<String> excluded, int need, int high, Instant now,
            com.palmyralabs.taskmesh.api.PartitionWeights weights, int[] budget) {
        if (weights == com.palmyralabs.taskmesh.api.PartitionWeights.NONE) {
            budget[0]--;
            return fetchUnpromoted(taskType, excluded, need);
        }
        return selectByShare(taskType, excluded, need, high, now, weights, budget);
    }

    /** Stamps and inserts one chunk of selected candidates; returns the hot rows created (0 if a peer had them all). */
    private int writeChunk(String taskType, List<TmTaskEntity> candidates, Instant now) {

        // Claim the slice BEFORE creating any hot row. Every node scans the same oldest rows,
        // so without an atomic gate here two promoters both act on the same slice and the loser
        // dies on a PK violation. Stamping first — guarded by promoted_at IS NULL — makes this
        // the same one-winner UPDATE the claim path uses: the loser's UPDATE touches 0 rows and
        // it selects again (see promoteBatch), having written nothing.
        List<String> candidateIds = candidates.stream().map(TmTaskEntity::getTaskId).toList();
        // Pruning hint only (see stampPromoted): oldest-first slices usually span 1-3 keys.
        Set<String> partitionKeys = candidates.stream().map(TmTaskEntity::getPartitionKey)
                .collect(Collectors.toSet());
        int won = taskRepository.stampPromoted(taskType, partitionKeys, candidateIds, now);
        if (won == 0) {
            return 0;
        }

        // One set-based INSERT ... SELECT for the whole slice, scoped to the rows this call
        // stamped — a partially-won slice must not create hot rows for a peer's share. This
        // used to be a per-row loop costing ~3N+4 statements; it is now exactly one, so a
        // 500-row batch no longer floods the same connections the drain is using.
        //
        // Rows are reserved to THIS node deliberately: the window is measured per node
        // (countClaimable is node-scoped), so each node promotes and owns its own working set.
        // That is what gives every node its own low..high of available work, and means a node
        // only ever claims rows reserved to itself — no cross-node claim contention at all.
        // The reservation window still lets a peer steal the set if this node dies.
        int inserted = inFlightRepository.insertPromotedSlice(taskType, partitionKeys, candidateIds, now, nodeId,
                TmTaskEntities.UNBOUNDED_MAX_RETRIES);
        if (window != null) {
            // The window has to know what we added, or the next cycle reads our own promotion
            // as consumption and the rate estimate runs away.
            window.promoted(inserted);
        }
        return inserted;
    }
}

package com.palmyralabs.taskmesh.max;
import com.palmyralabs.taskmesh.api.PartitionHoldFilter;
import com.palmyralabs.taskmesh.api.PartitionWeights;
import java.util.ArrayList;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.palmyralabs.taskmesh.max.entity.PartitionedTaskId;
import com.palmyralabs.taskmesh.max.entity.TaskId;
import com.palmyralabs.taskmesh.max.entity.TaskStatus;
import com.palmyralabs.taskmesh.max.entity.TmInFlightEntity;
import com.palmyralabs.taskmesh.max.entity.TmTaskEntity;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

import com.palmyralabs.taskmesh.api.AttemptCounters;
import com.palmyralabs.taskmesh.api.ClaimOutcome;
import com.palmyralabs.taskmesh.api.ClaimStrategy;
import com.palmyralabs.taskmesh.api.DuplicateEnqueueException;
import com.palmyralabs.taskmesh.api.NodeInfoProvider;
import com.palmyralabs.taskmesh.api.ReleaseOutcome;
import com.palmyralabs.taskmesh.api.ReleaseRequest;
import com.palmyralabs.taskmesh.api.RenewOutcome;
import com.palmyralabs.taskmesh.api.RetryPolicy;
import com.palmyralabs.taskmesh.api.TaskLedger;
import com.palmyralabs.taskmesh.api.TaskRef;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.List;

/**
 * The one {@code ClaimStrategy}/{@code TaskLedger} for this tier (D32 — no
 * single-node variant here; partitioning is a multi-node/scale concept, and a
 * 100-crore-row migration isn't a single-node workload). {@code partitionKey}
 * is caller-supplied and required (D32) — {@link #enqueue}/{@link #rerun}
 * throw {@link IllegalArgumentException} if it's missing, rather than
 * defaulting to an unpartitioned/default bucket.
 *
 * <p><b>Caller contract</b>: {@code (taskType, taskId)} must map to exactly
 * one, stable {@code partitionKey} — the same task re-enqueued must always
 * carry the same partition key. This ledger doesn't enforce it: {@code
 * tm_task}'s PK includes {@code partitionKey} so two different values could
 * technically coexist there, but {@code tm_in_flight}'s PK deliberately does
 * NOT include it (never physically partitioned, D32) — a caller that
 * violates this contract gets an unsupported, inconsistent hot-row state,
 * not a clean error.
 *
 * <p>Query/claim/release refer to the hot {@link TmInFlightRepository}
 * exclusively — {@code tm_task} is written only at enqueue and, as a cold
 * snapshot, on the terminal transition (where the final
 * {@code attempt_count}/{@code retry_count}/{@code max_retries} are copied
 * from the hot row before it's deleted).
 *
 * <p><b>{@code ClaimStrategy}'s three methods open no transaction of their own</b> —
 * the caller supplies the boundary (the engine does, via {@code TransactionRunner}),
 * which is what lets a terminal transition and the consumer's {@code onTerminal}
 * callback commit or roll back as one unit (D34). {@code TaskLedger}'s
 * {@code enqueue}/{@code rerun} keep their own, since nothing needs to compose
 * with them.
 *
 * <p><b>One lock order, everywhere: hot row, then cold.</b> Every write path here
 * touches {@code tm_in_flight} before {@code tm_task} — claim, release and rerun
 * alike ({@code enqueue} at this tier writes only the cold row, leaving the hot one
 * to the {@code BacklogPromoter}). It is forced by D33's claim-time termination,
 * which already holds the hot row by the time it discovers the task is terminal and
 * so can never take the cold row first; once one path is fixed that way, every other
 * path must match or they deadlock against each other (D34).
 *
 * <p>Four windows govern eligibility, all keyed off the hot row:
 * <ul>
 *   <li>{@code reservationWindow} — a freshly enqueued {@code QUEUED} row is
 *       reserved to the enqueuing node; another node may steal it only once
 *       the row is older than this window (so a producer gets first crack at
 *       its own work, but a crashed/overloaded producer never strands it).</li>
 *   <li>{@code reclaimWindow} — governs only the {@code claimed_at} refresh
 *       inside the claim UPDATE (write-minimization), never eligibility.</li>
 *   <li>{@code affinityWindow} — a {@code RELEASED} row's last owner gets
 *       first refusal on the re-claim.</li>
 *   <li>{@code claimTimeout} — a {@code CLAIMED} row whose owner went silent
 *       is presumed dead and stealable.</li>
 * </ul>
 * Node identity comes from the given {@link NodeInfoProvider} (D17); build one
 * instance per node.
 */
@RequiredArgsConstructor
public class PartitionedTaskLedger implements ClaimStrategy, TaskLedger {

    /** Reason code for a task terminated at claim time because its budget was already spent (D33). */
    static final String RETRY_BUDGET_EXHAUSTED = "RETRY_BUDGET_EXHAUSTED";


    private final TmTaskRepository taskRepository;
    private final TmInFlightRepository inFlightRepository;
    private final TransactionTemplate transactionTemplate;
    private final NodeInfoProvider nodeInfoProvider;
    private final RetryPolicy retryPolicy;
    private final Duration leaseDuration;
    private final Duration reclaimWindow;
    private final Duration affinityWindow;
    private final Duration claimTimeout;
    private final Duration reservationWindow;
    private static final Logger log = LoggerFactory.getLogger(PartitionedTaskLedger.class);

    /** Held partitions (e.g. paused Divisions): their retries are deferred at claim time. */
    private volatile PartitionHoldFilter holdFilter =
            PartitionHoldFilter.NONE;

    /** Partition weights (e.g. per-Division source health): the poll result is interleaved by them. */
    private volatile PartitionWeights partitionWeights =
            PartitionWeights.NONE;

    /** Installs the consumer's partition weights; null restores {@code NONE} (today's order). */
    public void setPartitionWeights(PartitionWeights partitionWeights) {
        this.partitionWeights = partitionWeights == null ? PartitionWeights.NONE
                : partitionWeights;
    }

    /** Installs the consumer's hold filter; null restores {@code NONE}. */
    public void setPartitionHoldFilter(PartitionHoldFilter holdFilter) {
        this.holdFilter = holdFilter == null ? PartitionHoldFilter.NONE : holdFilter;
    }

    @Override
    public ClaimOutcome claim(TaskRef taskRef) {
        Instant now = Instant.now();
        caps.pickedUp(taskRef);
        if (isHeld(taskRef) && deferHeldRetry(taskRef, now)) {
            // Not ours to run while the partition is held: LOST is the engine's silent "skip".
            return ClaimOutcome.LOST;
        }
        int rows = inFlightRepository.claim(taskRef.taskType(), taskRef.taskId(), nodeInfoProvider.nodeId(), now,
                now.minus(reclaimWindow), now.minus(reservationWindow), now.minus(affinityWindow), now.minus(claimTimeout),
                now.plus(leaseDuration));
        if (rows != 1) {
            return ClaimOutcome.LOST;
        }
        ClaimOutcome outcome = admitOrTerminate(taskRef);
        if (outcome == ClaimOutcome.WON) {
            caps.claimed(taskRef);
            drainRates.recordClaim(taskRef.taskType(), taskRef.partitionKey());
        }
        return outcome;
    }

    /** Running and waiting tasks per partition, and each poll's room (2026-12-02). */
    private final RunningCaps caps = new RunningCaps();

    /** Claims per partition, smoothed by the promoter's tick (2026-12-02). */
    private final PartitionDrainRates drainRates = new PartitionDrainRates();

    private List<TaskRef> claimableExcluding(Instant now, String taskType, Set<String> excluded, int n) {
        return excluded.isEmpty()
                ? inFlightRepository.findClaimable(nodeInfoProvider.nodeId(), now, now.minus(reservationWindow),
                        now.minus(affinityWindow), now.minus(claimTimeout), PageRequest.of(0, n))
                : inFlightRepository.findClaimableExcluding(nodeInfoProvider.nodeId(), now, now.minus(reservationWindow),
                        now.minus(affinityWindow), now.minus(claimTimeout), taskType, excluded, PageRequest.of(0, n));
    }

    private boolean isHeld(TaskRef taskRef) {
        try {
            PartitionHoldFilter filter = holdFilter;
            return filter.hasExclusions(taskRef.taskType())
                    && filter.excludedPartitionKeys(taskRef.taskType()).contains(taskRef.partitionKey());
        } catch (RuntimeException e) {
            // A failing filter must not stop first executions; a retry then simply runs.
            log.warn("PartitionHoldFilter failed for {}; treating it as not held", taskRef, e);
            return false;
        }
    }

    /**
     * A retry of a held partition is not run: its {@code next_retry_at} is pushed out by
     * the same backoff interval {@link #retryRelease} gave it ({@code retry_count + 1}), and
     * nothing else changes — no counter (no claim happened), no other table. Only a row that
     * is waiting to retry ({@code RELEASED}) and that this node may claim right now is
     * deferred, fenced on its current {@code retry_count} so a concurrent claim elsewhere
     * wins cleanly. Anything else — a first execution, a yielded task — returns false and
     * goes on to the ordinary claim.
     */
    private boolean deferHeldRetry(TaskRef taskRef, Instant now) {
        TmInFlightEntity hot = inFlightRepository.findById(new TaskId(taskRef.taskType(), taskRef.taskId())).orElse(null);
        if (hot == null || hot.getStatus() != TaskStatus.RELEASED) {
            return false;
        }
        Instant next = retryPolicy.nextRetryAt(hot.getRetryCount() + 1);
        int deferred = inFlightRepository.deferRetry(taskRef.taskType(), taskRef.taskId(), nodeInfoProvider.nodeId(),
                hot.getRetryCount(), next, now, now.minus(affinityWindow));
        if (deferred == 1) {
            log.debug("Retry of {} deferred to {}: partition {} is held", taskRef, next, taskRef.partitionKey());
        }
        return deferred == 1;
    }

    /**
     * Budget is spent at claim time (D33), so the check lives here as well as in
     * {@link #retryRelease}: {@code retryRelease} catches the ordinary path (a node
     * that survives and reports its failure), and this catches the one it structurally
     * cannot — a node that died mid-execution and never got to release at all.
     *
     * <p>Deliberately runs <b>after</b> the claim UPDATE rather than as another
     * condition inside it. Two reasons: the eligibility block stays byte-identical
     * to {@code findClaimable}'s (the drift that block must never suffer), and the
     * terminal write is fenced by ownership this call has just acquired, so no
     * other node can be running the task while it happens.
     *
     * <p>The terminal write joins the caller's transaction, so the claim and the
     * termination commit as one unit — and so a caller can hang its own work (the
     * engine hangs {@code TaskProcessor.onTerminal}) off the same transaction.
     *
     * <p>It takes {@code tm_in_flight} first (from the claim UPDATE), then
     * {@code tm_task} — the single hot-then-cold lock order every write path in this
     * class follows. It has to: the claim already holds the hot row by the time
     * terminality is known, so this path cannot take the cold row first, and
     * therefore no other path may either. {@code release} used to lock {@code tm_task}
     * first and a Postgres torture run deadlocked against this method 40 times out of
     * 40 — the shape a stale owner releasing work another node has just reclaimed
     * produces. See {@code PostgresTortureTest}, which now asserts it does not.
     */
    private ClaimOutcome admitOrTerminate(TaskRef taskRef) {
        TmInFlightEntity hot = inFlightRepository.findById(new TaskId(taskRef.taskType(), taskRef.taskId()))
                .orElseThrow(() -> new IllegalStateException("tm_in_flight row missing for " + taskRef + " despite a won claim"));
        if (hot.getRetryCount() <= Math.min(hot.getMaxRetries(), retryPolicy.maxRetries())) {
            return ClaimOutcome.WON;
        }
        terminateExhausted(taskRef, hot);
        return ClaimOutcome.EXHAUSTED;
    }

    private void terminateExhausted(TaskRef taskRef, TmInFlightEntity hot) {
        Instant now = Instant.now();
        // Snapshot the last ordinal that actually ran: the claim increment that tipped the budget
        // over belongs to an execution that is never going to happen, and the hot row carrying it
        // is about to be deleted anyway.
        taskRepository.terminalUpdate(taskRef.taskType(), taskRef.taskId(), taskRef.partitionKey(), TaskStatus.FAILED,
                hot.getAttemptCount(), hot.getRetryCount() - 1, hot.getMaxRetries(),
                RETRY_BUDGET_EXHAUSTED,
                "Retry budget exhausted with no reported outcome — the previous execution's node "
                        + "lost its lease or died without releasing", now);
        inFlightRepository.deleteByTaskTypeAndTaskId(taskRef.taskType(), taskRef.taskId());
    }

    @Override
    public RenewOutcome renew(TaskRef taskRef) {
        Instant now = Instant.now();
        int rows = inFlightRepository.renew(taskRef.taskType(), taskRef.taskId(), nodeInfoProvider.nodeId(), now, now.plus(leaseDuration));
        return rows == 1 ? RenewOutcome.RENEWED : RenewOutcome.LOST;
    }

    @Override
    public ReleaseOutcome release(TaskRef taskRef, ReleaseRequest request) {
        caps.released(taskRef);
        return switch (request.disposition()) {
            case COMPLETED -> terminalRelease(taskRef, TaskStatus.COMPLETED, request);
            case FAILED_TERMINAL -> terminalRelease(taskRef, TaskStatus.FAILED, request);
            case RETRY -> retryRelease(taskRef, request);
            case YIELD -> yieldRelease(taskRef);
        };
    }

    /**
     * Fenced via the hot-row delete — 0 rows means ownership was already lost,
     * so the cold row is never touched. The hot row's final counters are read
     * first and copied onto the cold snapshot (D-terminal-snapshot).
     */
    private ReleaseOutcome terminalRelease(TaskRef taskRef, TaskStatus terminalStatus, ReleaseRequest request) {
        // Hot row FIRST, then cold — the one lock order every path in this class uses, including
        // D33's claim-time termination, which cannot take the cold row first because the claim
        // UPDATE has already taken the hot one. Locking tm_task first here instead (as this used
        // to) gives release and a claim-time termination of the same task opposite orders, and a
        // Postgres torture run deadlocked on it 40 times out of 40 — the exact shape a stale owner
        // releasing work another node has just reclaimed produces. Ordering against enqueue is not
        // at risk: enqueue writes nothing for a task that already exists, and a task that does not
        // exist has nothing to release.
        TmInFlightEntity hot = inFlightRepository.findById(new TaskId(taskRef.taskType(), taskRef.taskId())).orElse(null);
        int deleted = inFlightRepository.deleteOwned(taskRef.taskType(), taskRef.taskId(), nodeInfoProvider.nodeId());
        if (deleted == 0 || hot == null) {
            return ReleaseOutcome.LOST_OWNERSHIP;
        }
        taskRepository.terminalUpdate(taskRef.taskType(), taskRef.taskId(), taskRef.partitionKey(), terminalStatus,
                hot.getAttemptCount(), hot.getRetryCount(), hot.getMaxRetries(), request.reasonCode(), request.errorSummary(), Instant.now());
        return ReleaseOutcome.OK;
    }

    /**
     * Retryable failure. Does <b>not</b> move a counter — {@code claim} spends the
     * budget (D33) — but it does decide, one step early, whether the next execution
     * would be over it: {@code retry_count + 1 > max_retries} means there is no next
     * execution, so the task is terminated here rather than being claimed once more
     * only to be terminated then. {@code max_retries = N} allows N+1 executions per
     * attempt, exactly the budget the old {@code attempt_count > max_attempts} check
     * gave. {@code attempt_count} is never touched here — only an operator
     * {@code rerun} moves the outer counter.
     */
    private ReleaseOutcome retryRelease(TaskRef taskRef, ReleaseRequest request) {
        Instant now = Instant.now();
        // Hot row first, then cold in the exhaustion branch — same single lock order as
        // terminalRelease, for the same reason.
        int fenced = inFlightRepository.markReleased(taskRef.taskType(), taskRef.taskId(), nodeInfoProvider.nodeId(), now);
        if (fenced == 0) {
            return ReleaseOutcome.LOST_OWNERSHIP;
        }

        TmInFlightEntity hot = inFlightRepository.findById(new TaskId(taskRef.taskType(), taskRef.taskId()))
                .orElseThrow(() -> new IllegalStateException("tm_in_flight row missing for " + taskRef + " despite a fenced hot-row release"));
        int nextRetry = hot.getRetryCount() + 1;
        int effectiveMaxRetries = Math.min(hot.getMaxRetries(), retryPolicy.maxRetries());

        if (nextRetry > effectiveMaxRetries) {
            // Exhausted — snapshot the final counters onto the cold row, then drop the just-RELEASED hot row.
            taskRepository.terminalUpdate(taskRef.taskType(), taskRef.taskId(), taskRef.partitionKey(), TaskStatus.FAILED,
                    hot.getAttemptCount(), hot.getRetryCount(), hot.getMaxRetries(), request.reasonCode(), request.errorSummary(), now);
            inFlightRepository.deleteByTaskTypeAndTaskId(taskRef.taskType(), taskRef.taskId());
            return ReleaseOutcome.EXHAUSTED;
        }

        // Within budget. Neither counter is written here — claim() spends the budget (D33), and
        // bumping it again would bill the same execution twice. All this sets is the gate for the
        // next execution, keyed off the ordinal claim is about to move the counter to, so prior
        // rerun history can't inflate a fresh attempt's backoff.
        // node_id retained (RELEASED, from markReleased) so the affinity window has a key.
        hot.setNextRetryAt(retryPolicy.nextRetryAt(nextRetry));
        hot.setUpdatedAt(now);
        inFlightRepository.save(hot);
        return ReleaseOutcome.OK;
    }

    /**
     * Cooperative hand-back while the lease is still held (D33) — the row
     * returns to {@code QUEUED} reserved to this node, the lease is dropped,
     * and neither the retry budget nor the backoff gate is touched, so it is
     * immediately claimable again once whatever caused the yield clears.
     * Fenced by {@code node_id} like every other release.
     */
    private ReleaseOutcome yieldRelease(TaskRef taskRef) {
        int fenced = inFlightRepository.markYielded(taskRef.taskType(), taskRef.taskId(),
                nodeInfoProvider.nodeId(), Instant.now());
        return fenced == 1 ? ReleaseOutcome.OK : ReleaseOutcome.LOST_OWNERSHIP;
    }

    @Override
    public List<TaskRef> pullPending(Instant now, int limit) {
        PartitionWeights weights = partitionWeights;
        if (weights == PartitionWeights.NONE) {
            return inFlightRepository.findClaimable(nodeInfoProvider.nodeId(), now, now.minus(reservationWindow),
                    now.minus(affinityWindow), now.minus(claimTimeout), PageRequest.of(0, limit));
        }
        // Shares: a partition at its share of the node's slots is left out of the page (one task type
        // is excluded in the query, the weighted one in practice); the others get at most their
        // remaining room. Room counts what runs here AND what still waits in the execution queue.
        RunningCaps.Poll poll = caps.startPoll(inFlightRepository.findRunning(nodeInfoProvider.nodeId()), weights,
                System.nanoTime());
        Map<String, Set<String>> fullByType = poll.fullByType();
        List<TaskRef> page;
        if (fullByType.size() == 1) {
            Map.Entry<String, Set<String>> full = fullByType.entrySet().iterator().next();
            page = claimableExcluding(now, full.getKey(), full.getValue(), limit);
        } else {
            page = inFlightRepository.findClaimable(nodeInfoProvider.nodeId(), now, now.minus(reservationWindow),
                    now.minus(affinityWindow), now.minus(claimTimeout), PageRequest.of(0, limit));
        }
        List<TaskRef> rows = new ArrayList<>(page.size());
        boolean trimmed = poll.admit(page, rows, limit);
        // Capped partitions' older rows crowd the page: look past them, excluding each partition as it
        // fills, up to MAX_REFILLS more queries (2026-12-02: with two capped partitions ahead a single
        // refill left ~17 tasks a poll and the workers idle).
        int refills = 0;
        boolean more = page.size() == limit;
        String type = RunningCaps.singleType(page);
        while (trimmed && more && rows.size() < limit && type != null && refills < RunningCaps.MAX_REFILLS) {
            refills++;
            int want = limit - rows.size();
            Set<String> full = poll.full(type);
            // The query sorts oldest first, so it returns the rows already taken again: ask for those
            // plus the ones wanted, or the refill comes back as duplicates and the page stays short.
            int already = (int) rows.stream()
                    .filter(r -> !(r.taskType().equals(type) && full.contains(r.partitionKey()))).count();
            List<TaskRef> next = claimableExcluding(now, type, full, already + want);
            more = next.size() == already + want;
            trimmed = poll.admit(next, rows, limit);
        }
        // The last query came back short: every row outside the full partitions is taken, so the
        // rows left out by their share fill the rest (work-conserving, 2026-12-02).
        int overflow = !more && rows.size() < limit ? poll.overflow(rows, limit) : 0;
        caps.handedOut(rows, System.nanoTime());
        if (log.isDebugEnabled()) {
            log.debug("poll limit {}: occupied {}, full {}, page {}, handed {} after {} refills, {} overflow",
                    limit, poll.occupied(), fullByType, RunningCaps.byPartition(page), RunningCaps.byPartition(rows),
                    refills, overflow);
        }
        if (rows.size() <= 1) {
            return rows;
        }
        // Same rows, reordered by partition weight: the engine pushes them into its FIFO queue in this
        // order, so a slow partition's tasks are spread out. Nothing is dropped: a partition not
        // measured yet is pushed as is (2026-12-02).
        return WeightedInterleave.order(rows, weights);
    }

    /**
     * Claimable rows of one partition, oldest first — the partitioned poller's dedicated query
     * (2026-12-03). The same eligibility as {@link #pullPending}; no shares, no interleave: the
     * partitioned queue enforces its limits when a worker takes a task.
     */
    public List<TaskRef> pullPendingInPartition(Instant now, String partitionKey, int limit) {
        return inFlightRepository.findClaimableInPartition(nodeInfoProvider.nodeId(), now,
                now.minus(reservationWindow), now.minus(affinityWindow), now.minus(claimTimeout), partitionKey,
                PageRequest.of(0, Math.max(1, limit)));
    }

    /**
     * Claimable rows outside the given partitions, oldest first (2026-12-03) — the partitioned
     * poller's query for every other partition, new ones included.
     */
    public List<TaskRef> pullPendingExcludingPartitions(Instant now, java.util.Collection<String> excluded,
                                                         int limit) {
        PageRequest page = PageRequest.of(0, Math.max(1, limit));
        return excluded.isEmpty()
                ? inFlightRepository.findClaimable(nodeInfoProvider.nodeId(), now, now.minus(reservationWindow),
                        now.minus(affinityWindow), now.minus(claimTimeout), page)
                : inFlightRepository.findClaimableNotInPartitions(nodeInfoProvider.nodeId(), now,
                        now.minus(reservationWindow), now.minus(affinityWindow), now.minus(claimTimeout), excluded,
                        page);
    }

    /**
     * How much claimable work this node has across every task type — {@link #pullPending}'s
     * eligibility, counted rather than listed and not scoped to one type.
     *
     * <p>Lives here rather than in {@link JpaBacklogPromoter} because this class already owns the
     * four eligibility windows; computing the cutoffs anywhere else would mean a second component
     * holding the same durations and drifting from them. Used to size the promoter's in-flight
     * window, so it deliberately measures what the poller can actually pick up <em>now</em> —
     * a row inside its {@code next_retry_at} backoff, or reserved to another node, is not it.
     */
    public long countClaimable(Instant now) {
        return inFlightRepository.countClaimable(nodeInfoProvider.nodeId(), now,
                now.minus(reservationWindow), now.minus(affinityWindow), now.minus(claimTimeout));
    }

    /**
     * {@link #countClaimable} per partition (2026-12-02), keyed {@link PartitionDrainRates#key}: the
     * promoter shares its window among partitions by drain rate.
     */
    public Map<String, Long> countClaimableByPartition(Instant now) {
        Map<String, Long> out = new HashMap<>();
        for (Object[] row : inFlightRepository.countClaimableByPartition(nodeInfoProvider.nodeId(), now,
                now.minus(reservationWindow), now.minus(affinityWindow), now.minus(claimTimeout))) {
            out.put(PartitionDrainRates.key((String) row[0], (String) row[1]), ((Number) row[2]).longValue());
        }
        return out;
    }

    /** Claims per second per partition on this node, fed by {@link #claim}. */
    PartitionDrainRates drainRates() {
        return drainRates;
    }

    @Override
    public AttemptCounters counters(TaskRef taskRef) {
        return inFlightRepository.findById(new TaskId(taskRef.taskType(), taskRef.taskId()))
                .map(hot -> new AttemptCounters(hot.getAttemptCount(), hot.getRetryCount()))
                // No hot row means the task just reached a terminal outcome — including the
                // claim-time exhaustion that deletes it (D33). The cold snapshot is then the
                // truth, and the caller still needs the pair to report what happened.
                .orElseGet(() -> taskRepository.findById(new PartitionedTaskId(taskRef.taskType(), taskRef.taskId(), taskRef.partitionKey()))
                        .map(cold -> new AttemptCounters(cold.getAttemptCount(), cold.getRetryCount()))
                        .orElse(AttemptCounters.NONE));
    }

    /**
     * Recreates the hot claim row (a terminal outcome may have deleted it),
     * reserved to this node, and forces the cold row back to {@code QUEUED} —
     * all in one transaction. No-op if the task was never enqueued (keeps the
     * cold/hot pair invariant intact). Refuses (throws) if a hot row already
     * exists in any status — see {@link #rerun} in {@code TaskLedger} for why.
     *
     * <p>{@code partitionKey} must be supplied by the caller — it's required
     * to even form the lookup key ({@link PartitionedTaskId}), since it's part
     * of {@code tm_task}'s PK. No fallback cross-partition lookup (D32: caller
     * always supplies it, or fail loud).
     */
    @Override
    public void rerun(TaskRef taskRef) {
        if (taskRef.partitionKey() == null) {
            throw new IllegalArgumentException("partitionKey is required for taskmesh-max: " + taskRef);
        }
        transactionTemplate.executeWithoutResult(status -> {
            PartitionedTaskId id = new PartitionedTaskId(taskRef.taskType(), taskRef.taskId(), taskRef.partitionKey());
            TmTaskEntity existing = taskRepository.findById(id).orElse(null);
            if (existing == null) {
                return;
            }
            TaskId hotId = new TaskId(taskRef.taskType(), taskRef.taskId());
            inFlightRepository.findById(hotId).ifPresent(hotRow -> {
                throw new IllegalStateException(
                        "Cannot rerun " + taskRef + " — a hot row already exists (status " + hotRow.getStatus()
                                + ", node '" + hotRow.getNodeId() + "'). rerun() only resurrects a task whose hot row "
                                + "was deleted by a terminal outcome; a still-live task doesn't need it — if it's "
                                + "genuinely stuck, the ordinary claim/lease recovery path will pick it back up.");
            });
            inFlightRepository.deleteByTaskTypeAndTaskId(taskRef.taskType(), taskRef.taskId());
            // New outer attempt, inner counter back to 0 (D33) — safe because
            // tm_attempt_history is keyed by both counters, so it can't collide.
            inFlightRepository.save(TmTaskEntities.newReservedRow(taskRef, nodeInfoProvider.nodeId(), existing.getAttemptCount() + 1, TmTaskEntities.NO_EXECUTION_YET));
            taskRepository.forceRequeue(taskRef.taskType(), taskRef.taskId(), taskRef.partitionKey(), Instant.now());
        });
    }

    /**
     * findById-then-save (both tables) is not atomic — two genuinely
     * concurrent callers for the same brand-new {@link TaskRef} can both
     * pass the empty check before either row exists, then collide on
     * {@code tm_task}'s primary key. {@link com.palmyralabs.taskmesh.engine.impl.InFlightSet}
     * doesn't protect this path — {@code enqueue()} runs before that gate.
     * Enqueue is documented as idempotent, so losing that race is not an
     * error: the other caller's rows are exactly the outcome this call wanted
     * too.
     *
     * <p>Only writes the cold {@code tm_task} row — unlike taskmesh-simple/-pro,
     * this tier's hot-row creation is entirely the wired
     * {@code BacklogPromoter}'s concern (see {@code NoopBacklogPromoter}/
     * {@code JpaBacklogPromoter}), called by the engine right after this
     * returns.
     *
     * <p>{@code partitionKey} is required (D32) — thrown loudly here rather
     * than silently accepted, since a {@code NULL} partition column breaks
     * physical partitioning on {@code tm_task} and there's no default bucket.
     */
    @Override
    public void enqueue(TaskRef taskRef) {
        if (taskRef.partitionKey() == null) {
            throw new IllegalArgumentException("partitionKey is required for taskmesh-max: " + taskRef);
        }
        // Opens no transaction of its own, so the caller can put this and the BacklogPromoter's
        // hot-row creation in one (D34) — at this tier that halves the commit count per enqueue,
        // since the two are always called back to back. The lost race is rethrown rather than
        // swallowed because swallowing only works while the failed insert is isolated: inside a
        // caller's transaction the violation has already marked it rollback-only.
        try {
            PartitionedTaskId id = new PartitionedTaskId(taskRef.taskType(), taskRef.taskId(), taskRef.partitionKey());
            if (taskRepository.findById(id).isEmpty()) {
                taskRepository.save(TmTaskEntities.newQueuedRow(taskRef));
            }
        } catch (DataIntegrityViolationException e) {
            throw new DuplicateEnqueueException(taskRef, e);
        }
    }
}

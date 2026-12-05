package com.palmyralabs.taskmesh.engine;

import java.time.Instant;

import com.palmyralabs.taskmesh.api.ClaimStrategy;
import com.palmyralabs.taskmesh.api.ReleaseOutcome;
import com.palmyralabs.taskmesh.api.ReleaseRequest;
import com.palmyralabs.taskmesh.api.TaskLedger;
import com.palmyralabs.taskmesh.api.TaskRef;

/**
 * The ledger's logic shared by every tier; how a tier stores it is its own (2026-12-04).
 *
 * <p>Today this is the release path only: which release a request is, and when a yielded row is
 * claimable again. Each tier implements the four steps against its own tables, with its own
 * fencing, lock order and snapshots. Claim, enqueue and rerun stay in the tiers for now.
 */
public abstract class AbstractTaskLedger implements ClaimStrategy, TaskLedger {

    @Override
    public final ReleaseOutcome release(TaskRef taskRef, ReleaseRequest request) {
        releasing(taskRef);
        return switch (request.disposition()) {
            case COMPLETED -> completedRelease(taskRef, request);
            case FAILED_TERMINAL -> failedRelease(taskRef, request);
            case RETRY -> retryRelease(taskRef, request);
            // An ordinary yield is claimable at once (null); a ClaimCheck hold names its time.
            case YIELD -> yieldRelease(taskRef, request.notBefore());
        };
    }

    /** Called before every release, whatever its outcome. Default: nothing. */
    protected void releasing(TaskRef taskRef) {
    }

    /** Terminal success: fenced on ownership; the cold row gets the final counters. */
    protected abstract ReleaseOutcome completedRelease(TaskRef taskRef, ReleaseRequest request);

    /** Terminal failure: as {@link #completedRelease}, with the request's reason. */
    protected abstract ReleaseOutcome failedRelease(TaskRef taskRef, ReleaseRequest request);

    /**
     * Retryable failure: within budget the row waits for its backoff, past it the task ends FAILED
     * ({@link ReleaseOutcome#EXHAUSTED}).
     */
    protected abstract ReleaseOutcome retryRelease(TaskRef taskRef, ReleaseRequest request);

    /**
     * Hands the row back as yielded, with no retry charged on the claim that picks it up, claimable
     * again from {@code claimableAt}, or at once when it is null (the release's own "now"). Fenced on
     * ownership.
     */
    protected abstract ReleaseOutcome yieldRelease(TaskRef taskRef, Instant claimableAt);
}

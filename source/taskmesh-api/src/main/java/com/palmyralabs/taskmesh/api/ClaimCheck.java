package com.palmyralabs.taskmesh.api;

import java.time.Instant;

/**
 * The application's say over a task this node has just claimed, before it runs (2026-12-04).
 *
 * <p>Asked after the claim has won, never before: the claim stays the multi-node gate, so the
 * check always looks at a task this node owns. It runs outside the claim's transaction and before
 * {@link TaskProcessor#onStart}. The context is the one the execution will use; its payload is
 * loaded only if the check asks for it, and {@code process} then reuses it.
 *
 * <ul>
 * <li>{@link ClaimVerdict#CONTINUE}: the task runs.</li>
 * <li>{@link ClaimVerdict#HOLD}: the task is handed back as yielded, claimable again at
 * {@link #nextRetryAt} but never sooner than the retry policy's first backoff from now. A null or
 * throwing {@code nextRetryAt} gets that floor too.</li>
 * <li>{@link ClaimVerdict#CANCEL}: the task ends FAILED with reason code {@code CANCELLED};
 * {@link TaskProcessor#onTerminal} is called, no incident is opened.</li>
 * </ul>
 *
 * <p>If {@link #check} throws, the task runs: a broken check never stops the work. The check runs
 * on every claim, operator re-runs included; {@link TaskInfo#attemptCount} tells them apart.
 */
public interface ClaimCheck {

    /** Runs everything: the default when the application supplies no check. */
    ClaimCheck NONE = new ClaimCheck() {
        @Override
        public ClaimVerdict check(TaskContext ctx) {
            return ClaimVerdict.CONTINUE;
        }

        @Override
        public Instant nextRetryAt(TaskContext ctx) {
            return null;
        }
    };

    ClaimVerdict check(TaskContext ctx);

    /** When a held task may be claimed again. Asked only after {@link ClaimVerdict#HOLD}. */
    Instant nextRetryAt(TaskContext ctx);
}

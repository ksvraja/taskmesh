package com.palmyralabs.taskmesh.api;

/** What a {@link ClaimCheck} says about a task this node has just claimed (2026-12-04). */
public enum ClaimVerdict {
    /** Run it now: the ordinary path. */
    CONTINUE,
    /**
     * Do not run it yet: hand it back, claimable again at {@link ClaimCheck#nextRetryAt}. The retry
     * the claim charged stands, and the claim that picks it back up is free.
     */
    HOLD,
    /** Do not run it at all: it ends FAILED with reason code {@code CANCELLED}. */
    CANCEL
}

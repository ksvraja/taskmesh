package com.palmyralabs.taskmesh.api;

import java.time.Instant;

/**
 * @param notBefore for a {@code YIELD} only: when the row is claimable again. Null means at once
 *                  (an ordinary yield); a {@link ClaimCheck} hold sets it (2026-12-04).
 */
public record ReleaseRequest(TerminalDisposition disposition, String reasonCode, String errorSummary,
                             Instant notBefore) {

    public ReleaseRequest(TerminalDisposition disposition, String reasonCode, String errorSummary) {
        this(disposition, reasonCode, errorSummary, null);
    }

    public static ReleaseRequest completed() {
        return new ReleaseRequest(TerminalDisposition.COMPLETED, null, null);
    }

    /** Retryable failure — burns one unit of retry budget and applies backoff. */
    public static ReleaseRequest retry(String reasonCode, String errorSummary) {
        return new ReleaseRequest(TerminalDisposition.RETRY, reasonCode, errorSummary);
    }

    /**
     * Cooperative hand-back of unfinished work — no budget consumed, no
     * backoff gate. Named {@code yielded} rather than {@code yield} because
     * {@code yield} is a restricted identifier in Java and cannot be invoked
     * unqualified.
     */
    public static ReleaseRequest yielded(String reasonCode, String errorSummary) {
        return new ReleaseRequest(TerminalDisposition.YIELD, reasonCode, errorSummary);
    }

    /** A yield claimable again only from {@code notBefore} on: a {@link ClaimCheck} hold (2026-12-04). */
    public static ReleaseRequest heldUntil(String reasonCode, Instant notBefore) {
        return new ReleaseRequest(TerminalDisposition.YIELD, reasonCode, null, notBefore);
    }

    public static ReleaseRequest failedTerminal(String reasonCode, String errorSummary) {
        return new ReleaseRequest(TerminalDisposition.FAILED_TERMINAL, reasonCode, errorSummary);
    }
}

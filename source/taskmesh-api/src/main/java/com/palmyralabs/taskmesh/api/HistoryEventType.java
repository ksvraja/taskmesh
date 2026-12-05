package com.palmyralabs.taskmesh.api;

public enum HistoryEventType {
    STARTED,
    COMPLETED,
    FAILED,
    RETRIED,
    OWNERSHIP_LOST,
    PAUSED,
    /** Unfinished work handed back on a shutdown or cluster pause — no retry charged (2026-12-02). */
    YIELDED,
    /** A {@link ClaimCheck} held the task after its claim; the detail carries when it is due (2026-12-04). */
    HELD,
    HEARTBEAT
}

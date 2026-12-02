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
    HEARTBEAT
}

package com.palmyralabs.taskmesh.api;

import java.time.Duration;

public interface MetricsReporter {

    void taskClaimed(String taskType);

    void taskCompleted(String taskType, Duration duration);

    void taskRetried(String taskType, String reasonCode);

    void taskFailed(String taskType, String reasonCode);

    /**
     * Unfinished work handed back on a shutdown or cluster pause, no retry charged (2026-12-02).
     * Default no-op, so existing reporters need no change.
     */
    default void taskYielded(String taskType, String reason) {
    }
}

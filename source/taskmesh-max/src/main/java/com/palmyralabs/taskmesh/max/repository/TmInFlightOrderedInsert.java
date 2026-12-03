package com.palmyralabs.taskmesh.max.repository;

import java.time.Instant;
import java.util.List;

/**
 * Promotion's ordered insert (2026-12-02), a fragment of {@link TmInFlightRepository}: the hot rows of
 * one chunk with {@code created_at = marker + position}, so the poller's
 * {@code ORDER BY next_retry_at, created_at} reads the chunk in the order the promoter laid it out
 * (interleaved by partition weight) rather than in whatever order the database returns ties.
 */
public interface TmInFlightOrderedInsert {

    /**
     * {@link TmInFlightRepository#insertPromotedSlice} with a per-row {@code created_at}: the row at
     * index {@code i} of {@code taskIds} gets {@code marker + i} microseconds. Same guards: only rows
     * this call stamped ({@code promoted_at = marker}) and with no hot row yet. One statement.
     *
     * @return the hot rows created
     */
    int insertPromotedInOrder(String taskType, List<String> partitionKeys, List<String> taskIds, Instant marker,
                              String nodeId, int maxRetries);
}

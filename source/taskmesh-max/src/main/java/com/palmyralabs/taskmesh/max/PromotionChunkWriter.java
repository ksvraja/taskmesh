package com.palmyralabs.taskmesh.max;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import com.palmyralabs.taskmesh.max.entity.TmTaskEntity;
import com.palmyralabs.taskmesh.max.repository.TmInFlightRepository;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/**
 * Writes one chunk of selected rows into {@code tm_in_flight}: stamp {@code promoted_at} first (the
 * one-winner gate — every node selects the same oldest rows, and a peer that stamped a row first
 * keeps it), then one set-based {@code INSERT ... SELECT} for the rows this call won, reserved to
 * this node, each with {@code created_at = marker + its position} so the chunk keeps the order it was
 * given. The caller commits each chunk in its own transaction.
 */
final class PromotionChunkWriter {

    private final TmTaskRepository taskRepository;
    private final TmInFlightRepository inFlightRepository;
    private final String nodeId;
    private final InFlightWindow window;

    PromotionChunkWriter(TmTaskRepository taskRepository, TmInFlightRepository inFlightRepository, String nodeId,
                         InFlightWindow window) {
        this.taskRepository = taskRepository;
        this.inFlightRepository = inFlightRepository;
        this.nodeId = nodeId;
        this.window = window;
    }

    /** Returns the hot rows created: 0 if a peer had them all, fewer than asked if it had some. */
    int write(String taskType, List<TmTaskEntity> rows, Instant marker) {
        List<String> ids = rows.stream().map(TmTaskEntity::getTaskId).toList();
        // A partition-pruning hint for the stamp: the chunk's partitions only.
        Set<String> partitions = rows.stream().map(TmTaskEntity::getPartitionKey).collect(Collectors.toSet());
        if (taskRepository.stampPromoted(taskType, partitions, ids, marker) == 0) {
            return 0;
        }
        // In the given order: created_at = marker + position, which the poller sorts by (2026-12-02).
        int inserted = inFlightRepository.insertPromotedInOrder(taskType, List.copyOf(partitions), ids, marker,
                nodeId, TmTaskEntities.UNBOUNDED_MAX_RETRIES);
        if (window != null) {
            // The window must know what was added, or it reads this promotion as consumption.
            window.promoted(inserted);
        }
        return inserted;
    }
}

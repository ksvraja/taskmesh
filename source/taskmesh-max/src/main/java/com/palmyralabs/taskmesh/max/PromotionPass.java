package com.palmyralabs.taskmesh.max;

import java.util.TreeMap;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

import org.springframework.data.domain.PageRequest;
import org.springframework.transaction.support.TransactionTemplate;

import com.palmyralabs.taskmesh.api.PartitionWeights;
import com.palmyralabs.taskmesh.max.entity.TmTaskEntity;
import com.palmyralabs.taskmesh.max.repository.TmTaskRepository;

/**
 * One promotion pass (2026-12-02): oldest rows first, in runs of at most one commit chunk.
 *
 * <ol>
 * <li><b>Runs 1-6</b>: select the oldest unpromoted rows, skipping the excluded partitions (held,
 *     or at their target); keep each partition's rows up to its room; write. Stops when the
 *     window is full (counted rows), when a run finds less than it asked for (the backlog that is
 *     not excluded is used up), or after six runs.</li>
 * <li><b>Run 7</b>, only if something was excluded and the node is still below its high mark by
 *     raw rows: the oldest rows with no exclusions, shared among their partitions by weight. A
 *     safety net for rates that lag a recovery; bounded by raw rows so it cannot pile up.</li>
 * </ol>
 * A chunk that loses rows to a peer node is simply followed by the next run, which selects again.
 */
@lombok.extern.slf4j.Slf4j
final class PromotionPass {

    static final int COMMIT_CHUNK = 512;
    static final int FILTERED_RUNS = 6;

    private final TmTaskRepository taskRepository;
    private final TransactionTemplate tx;
    private final PromotionChunkWriter writer;

    PromotionPass(TmTaskRepository taskRepository, TransactionTemplate tx, PromotionChunkWriter writer) {
        this.taskRepository = taskRepository;
        this.tx = tx;
        this.writer = writer;
    }

    /**
     * Promotes up to {@code limit} rows towards {@code high}; returns the rows promoted.
     * {@code recount} re-measures the node's rows after a chunk was partly lost to a peer.
     */
    int run(String taskType, PromotionTargets targets, int high, int limit, PartitionWeights weights, Instant now,
            Supplier<Map<String, Long>> recount) {
        int total = 0;
        int chunkNo = 0;
        boolean excludedAny = false;
        for (int run = 0; run < FILTERED_RUNS; run++) {
            int want = (int) Math.min(Math.min(COMMIT_CHUNK, limit - total), high - targets.counted());
            if (want <= 0) {
                return total;
            }
            Set<String> excluded = targets.excluded();
            excludedAny |= !targets.full().isEmpty();
            List<TmTaskEntity> rows = select(taskType, excluded, want);
            if (rows.isEmpty()) {
                break;
            }
            List<TmTaskEntity> kept = keepUpTo(rows, want, p -> targets.room(p));
            excludedAny |= kept.size() < rows.size();
            int won = write(taskType, kept, marker(now, chunkNo++), weights, targets, recount);
            total += won;
            if (log.isDebugEnabled()) {
                log.debug("promotion run {}: want {}, excluded {}, selected {}, kept {}, won {}, counted {}",
                        run + 1, want, excluded, byPartition(rows), byPartition(kept), won, targets.counted());
            }
            if (rows.size() < want && won == kept.size()) {
                break;   // nothing more outside the exclusions, and no peer took anything
            }
        }
        int room = (int) Math.min(Math.min(COMMIT_CHUNK, limit - total), high - targets.raw());
        if (excludedAny && room > 0) {
            // Targets lifted, holds kept: a paused partition is never promoted.
            List<TmTaskEntity> rows = select(taskType, targets.held(), room);
            List<TmTaskEntity> kept = byWeight(rows, room, weights);
            total += write(taskType, kept, marker(now, chunkNo), weights, targets, recount);
            log.debug("promotion run 7: room {}, selected {}, kept {}", room, byPartition(rows), byPartition(kept));
        }
        return total;
    }

    private static Map<String, Integer> byPartition(List<TmTaskEntity> rows) {
        Map<String, Integer> out = new TreeMap<>();
        rows.forEach(r -> out.merge(r.getPartitionKey(), 1, Integer::sum));
        return out;
    }

    private List<TmTaskEntity> select(String taskType, Set<String> excluded, int n) {
        List<TmTaskEntity> rows = tx.execute(status -> excluded.isEmpty()
                ? taskRepository.findUnpromoted(taskType, PageRequest.of(0, n))
                : taskRepository.findUnpromotedExcluding(taskType, excluded, PageRequest.of(0, n)));
        return rows == null ? List.of() : rows;
    }

    /**
     * Each chunk's marker ({@code promoted_at} and {@code next_retry_at}), a chunk's width apart: its
     * rows' {@code created_at} run {@code marker + 0 .. marker + 511} microseconds, so chunks never
     * overlap in the poller's {@code ORDER BY next_retry_at, created_at}.
     */
    static Instant marker(Instant now, int chunkNo) {
        return now.plus((long) chunkNo * COMMIT_CHUNK, ChronoUnit.MICROS);
    }

    /**
     * Writes one chunk laid out by partition weight (2026-12-02): the rows are interleaved like the
     * poller's page and inserted with {@code created_at} in that order, so the poller's oldest-first
     * page already holds every partition in proportion instead of one partition's block.
     */
    private int write(String taskType, List<TmTaskEntity> selected, Instant marker, PartitionWeights weights,
                      PromotionTargets targets, Supplier<Map<String, Long>> recount) {
        if (selected.isEmpty()) {
            return 0;
        }
        List<TmTaskEntity> rows = WeightedInterleave.order(selected, TmTaskEntity::getTaskType,
                TmTaskEntity::getPartitionKey, weights);
        Integer result = tx.execute(status -> writer.write(taskType, rows, marker));
        int won = result == null ? 0 : result;
        if (won == rows.size()) {
            Map<String, Integer> perPartition = new HashMap<>();
            rows.forEach(r -> perPartition.merge(r.getPartitionKey(), 1, Integer::sum));
            perPartition.forEach(targets::added);
        } else if (won > 0) {
            // A peer took part of the chunk: which rows were ours is only known to the database.
            Map<String, Long> measured = recount.get();
            if (measured != null) {
                targets.refresh(measured);
            }
        }
        return won;
    }

    /**
     * Keeps rows in their order, each partition up to {@code room}, and at most {@code limit} in all;
     * the rest stay unpromoted. Used by the filtered runs (room = target - in flight).
     */
    static List<TmTaskEntity> keepUpTo(List<TmTaskEntity> rows, int limit, ToLongFunction<String> room) {
        Map<String, Long> taken = new HashMap<>();
        List<TmTaskEntity> kept = new ArrayList<>(Math.min(rows.size(), limit));
        for (TmTaskEntity r : rows) {
            if (kept.size() >= limit) {
                break;
            }
            long n = taken.getOrDefault(r.getPartitionKey(), 0L);
            if (n < room.applyAsLong(r.getPartitionKey())) {
                kept.add(r);
                taken.put(r.getPartitionKey(), n + 1);
            }
        }
        return kept;
    }

    /**
     * Run 7's split: {@code limit} shared by weight among the partitions present in {@code rows};
     * a share a partition cannot use (too few of its rows were fetched) goes to the others.
     */
    static List<TmTaskEntity> byWeight(List<TmTaskEntity> rows, int limit, PartitionWeights weights) {
        Map<String, Double> w = new LinkedHashMap<>();
        rows.forEach(r -> w.computeIfAbsent(r.getPartitionKey(),
                p -> Math.max(0.01, weights.weight(r.getTaskType(), p))));
        double sum = w.values().stream().mapToDouble(Double::doubleValue).sum();
        List<TmTaskEntity> kept = keepUpTo(rows, limit, p -> (long) Math.ceil(limit * w.get(p) / sum));
        if (kept.size() < limit) {
            List<TmTaskEntity> rest = new ArrayList<>(rows);
            rest.removeAll(kept);
            for (TmTaskEntity r : rest) {
                if (kept.size() >= limit) {
                    break;
                }
                kept.add(r);
            }
        }
        return kept;
    }
}

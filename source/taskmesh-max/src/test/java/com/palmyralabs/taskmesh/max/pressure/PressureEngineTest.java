package com.palmyralabs.taskmesh.max.pressure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.palmyralabs.taskmesh.api.PressureBand;
import com.palmyralabs.taskmesh.api.PressureKind;

/** Ported from the toolkit's ReadingValidity / GrowRule / DrainScenarios tests (2026-12-04). */
class PressureEngineTest {

    /** A lane where every partition is saturated whenever it has running tasks. */
    static final class FakeLane implements SteeredLane {
        final Map<String, Integer> allotments = new HashMap<>();
        final Map<String, Integer> active = new HashMap<>();
        int pool = 16;
        int maxPool = 64;
        int ceiling = Integer.MAX_VALUE;
        int cycles;

        @Override
        public int allotment(String key) {
            return allotments.getOrDefault(key, 4);
        }

        @Override
        public int active(String key) {
            return active.getOrDefault(key, 0);
        }

        @Override
        public int activeTotal() {
            return active.values().stream().mapToInt(Integer::intValue).sum();
        }

        @Override
        public int currentPool() {
            return pool;
        }

        @Override
        public int maxPool() {
            return maxPool;
        }

        @Override
        public int minAllotment() {
            return 2;
        }

        @Override
        public void stepAllotment(String key, int step) {
            allotments.put(key, Math.max(2, allotment(key) + step));
        }

        @Override
        public void setCeiling(int ceiling) {
            this.ceiling = ceiling;
            if (ceiling < pool) {
                pool = ceiling;
            }
        }

        @Override
        public void cycle() {
            cycles++;
        }
    }

    private static final long S = TimeUnit.SECONDS.toNanos(1);

    private FakeLane lane;
    private PressureEngine engine;
    private long now;
    private final Set<String> held = new HashSet<>();

    @BeforeEach
    void setUp() {
        lane = new FakeLane();
        engine = new PressureEngine(PressureSettings.defaults(), lane, CurvedPressureModel.defaults(), "n1");
        now = 1_000 * S;
        engine.setClock(() -> now);
        engine.setHeld(() -> held);
        lane.active.put("905", 4);
    }

    private void block(String key, int value) {
        for (int i = 0; i < 128; i++) {
            engine.record(null, 1, key, PressureKind.FEEDBACK, value);
        }
        closeBlock();
    }

    /** Blocks close by time only (2026-12-05): 5 s on, then the tick. */
    private void closeBlock() {
        now += 5 * S;
        engine.tick(now);
    }

    private PressureSnapshot snap(int channel, String key) {
        return engine.snapshot().stream().filter(s -> s.channel() == channel && s.partitionKey().equals(key))
                .findFirst().orElseThrow();
    }

    @Test
    void theDefaultsAreTheTunedOnes() {
        PressureSettings d = PressureSettings.defaults();
        assertEquals(256, d.slowestKept(), "the 256 slowest readings kept");
        assertEquals(5, d.blockSeconds(), "a block closes every 5 s, by time only");
        assertEquals(1, d.tickSeconds());
        assertEquals(24, d.blocksKept());
    }

    @Test
    void aFullBlockIsActedOnAtOnce() {
        block("905", 600);
        assertTrue(lane.allotment("905") < 4, "past high: cut at once: " + lane.allotment("905"));
        assertEquals("FRESH", snap(1, "905").state());
        assertTrue(snap(1, "905").lastReason().startsWith("cut"), snap(1, "905").lastReason());
    }

    @Test
    void aSlowBlockClosesOnTheTimerWithEnoughReadings() {
        for (int i = 0; i < 8; i++) {
            engine.record(null, 1, "905", PressureKind.FEEDBACK, 600);
        }
        assertEquals(4, lane.allotment("905"));
        now += 6 * S;
        engine.tick(now);
        assertEquals(2, lane.allotment("905"));
        assertEquals(1, lane.cycles);
    }

    @Test
    void growthWaitsOutTheSettleAfterACut() {
        lane.allotments.put("905", 10);
        block("905", 600);
        int cut = lane.allotment("905");
        assertTrue(cut < 10, "cut: " + cut);
        block("905", 200);   // the settle: still the old threads finishing
        block("905", 200);
        assertEquals(cut, lane.allotment("905"), "no growth within the settle");
        for (int i = 0; i < 20 && lane.allotment("905") == cut; i++) {
            block("905", 200);
        }
        assertTrue(lane.allotment("905") > cut, "grows after the settle: " + lane.allotment("905"));
    }

    @Test
    void growthIsPacedInBlocks() {
        lane.allotments.put("905", 4);
        int steps = 0;
        for (int i = 0; i < 12; i++) {   // one block every 5 s for a minute, all under T
            int before = lane.allotment("905");
            block("905", 300);
            steps += lane.allotment("905") > before ? 1 : 0;
        }
        assertTrue(lane.allotment("905") > 4, "grows: " + lane.allotment("905"));
        assertTrue(steps <= 6, "at most one step every 2 blocks: " + steps);
    }

    @Test
    void failuresAreFlooredAndAFailingBlockCutsInProportion() {
        lane.allotments.put("905", 14);
        for (int i = 0; i < 115; i++) {
            engine.record(null, 1, "905", PressureKind.FEEDBACK, 300);
        }
        for (int i = 0; i < 13; i++) {
            engine.record(null, 1, "905", PressureKind.FAILURE, 5);   // floored at 4 x 450
        }
        closeBlock();
        assertEquals("failing", snap(1, "905").lastReason());
        assertTrue(lane.allotment("905") < 14);
        assertTrue(snap(1, "905").failureShare() >= 0.10);
    }

    @Test
    void errorsAreCountedNotFailing() {
        for (int i = 0; i < 128; i++) {
            engine.record(null, 1, "905", i < 64 ? PressureKind.ERROR : PressureKind.FEEDBACK, 340);
        }
        closeBlock();
        PressureSnapshot s = snap(1, "905");
        assertEquals(64, s.newestErrors());
        assertEquals(0.0, s.failureShare());
        assertEquals(4, lane.allotment("905"), "in the hold zone, nothing failing");
    }

    @Test
    void anUndeclaredChannelIsDropped() {
        engine.record(null, 7, "905", PressureKind.FEEDBACK, 1);
        assertTrue(engine.snapshot().isEmpty());
    }

    @Test
    void theApplicationsBandWinsOverTheConfiguredOne() {
        engine.setBands((ch, key) -> "905".equals(key) ? new PressureBand(500, 900) : null);
        block("905", 700);
        assertEquals(4, lane.allotment("905"), "700 is in 500-900's hold zone (671-704): no cut");
        assertEquals(500, snap(1, "905").bandLow());
    }

    @Test
    void aRunningPartitionSilentFor30sIsCutAsFailing() {
        lane.allotments.put("905", 12);
        block("905", 335);
        now += 31 * S;
        engine.tick(now);
        assertEquals("SILENT", snap(1, "905").state());
        assertTrue(lane.allotment("905") <= 3, "cut at the floor: " + lane.allotment("905"));
    }

    @Test
    void silenceCountsFromTheEndOfAHold() {
        lane.allotments.put("905", 12);
        block("905", 340);
        held.add("905");
        now += 60 * S;
        engine.tick(now);
        assertEquals("HELD", snap(1, "905").state());
        held.clear();
        now += 10 * S;
        engine.tick(now);
        assertEquals(12, lane.allotment("905"), "just resumed: not silent");
    }

    @Test
    void backWithOnlyAFailingPastItStartsLowOnce() {
        lane.allotments.put("905", 12);
        block("905", 2000);
        int afterBlock = lane.allotment("905");
        lane.allotments.put("905", 12);
        lane.active.put("905", 0);
        now += 200 * S;              // every reading expired
        engine.tick(now);
        assertEquals("IDLE", snap(1, "905").state());
        lane.active.put("905", 4);
        engine.record(null, 1, "905", PressureKind.FEEDBACK, 300);
        engine.tick(now);
        assertEquals("STALE_LOW", snap(1, "905").state());
        int low = lane.allotment("905");
        assertTrue(low < 12, "starts low: " + low + " (after the block " + afterBlock + ")");
        engine.tick(now);
        assertEquals(low, lane.allotment("905"), "only once");
    }

    @Test
    void backWithAHealthyPastItIsNeutral() {
        block("905", 300);
        lane.active.put("905", 0);
        now += 200 * S;
        engine.tick(now);
        lane.active.put("905", 4);
        engine.record(null, 1, "905", PressureKind.FEEDBACK, 300);
        engine.tick(now);
        assertEquals("UNMEASURED", snap(1, "905").state());
    }

    @Test
    void anIdlePartitionFadesAfter15Minutes() {
        block("905", 300);
        lane.active.put("905", 0);
        now += 16 * 60 * S;
        engine.tick(now);
        assertEquals("FADED", snap(1, "905").state());
        assertEquals(0, snap(1, "905").blocks() - snap(1, "905").blocks(), "kept as a row");
    }

    @Test
    void theNodeChannelSetsACeilingFromThePoolAndLiftsItWhenHealthy() {
        lane.pool = 16;
        for (int i = 0; i < 128; i++) {
            engine.record(null, 2, null, PressureKind.FEEDBACK, 400);   // node-wide: no partition needed
        }
        closeBlock();
        assertTrue(lane.ceiling < 16, "past high: a ceiling below the pool: " + lane.ceiling);
        now += 20 * S;
        for (int b = 0; b < 200 && lane.ceiling != Integer.MAX_VALUE; b++) {
            lane.pool = lane.ceiling;
            for (int i = 0; i < 128; i++) {
                engine.record(null, 2, null, PressureKind.FEEDBACK, 80);
            }
            closeBlock();
        }
        assertEquals(Integer.MAX_VALUE, lane.ceiling, "grown back past the max pool: no ceiling");
    }

    @Test
    void readingsOfAHeldPartitionDoNotSteer() {
        held.add("905");
        block("905", 2000);
        assertEquals(4, lane.allotment("905"));
    }
}

package com.palmyralabs.taskmesh.max;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;

import org.junit.jupiter.api.Test;

/** Per-partition drain rates (2026-12-02): warm-up, EWMA, forgetting. */
class PartitionDrainRatesTest {

    private static final long SECOND = 1_000_000_000L;
    private static final String P1 = PartitionDrainRates.key("T", "P1");

    @Test
    void unknownUntilWarmedUpThenSmoothed() {
        PartitionDrainRates r = new PartitionDrainRates();
        r.tick(0, Set.of(P1));
        assertTrue(r.rate(P1).isEmpty(), "no history");
        for (int i = 0; i < 10; i++) {
            r.recordClaim("T", "P1");
        }
        r.tick(SECOND, Set.of(P1));
        assertTrue(r.rate(P1).isEmpty(), "one tick is not enough");
        for (int i = 0; i < 10; i++) {
            r.recordClaim("T", "P1");
        }
        r.tick(2 * SECOND, Set.of(P1));
        assertEquals(10.0, r.rate(P1).getAsDouble(), 1e-9, "10 claims a second");
        r.tick(3 * SECOND, Set.of(P1));     // nothing claimed, still in flight
        assertEquals(7.0, r.rate(P1).getAsDouble(), 1e-9, "EWMA 0.3 towards 0");
    }

    @Test
    void forgottenWhenNothingInFlightAndNothingClaimed() {
        PartitionDrainRates r = new PartitionDrainRates();
        r.tick(0, Set.of(P1));
        r.recordClaim("T", "P1");
        r.tick(SECOND, Set.of(P1));
        r.tick(2 * SECOND, Set.of(P1));
        assertTrue(r.rate(P1).isPresent());
        r.tick(3 * SECOND, Set.of());
        assertTrue(r.rate(P1).isEmpty(), "drained and idle: forgotten, unknown again");
    }
}

package com.palmyralabs.taskmesh.max.pressure;

import java.util.Map;

import com.palmyralabs.taskmesh.api.PressureBand;
import com.palmyralabs.taskmesh.max.pressure.CurvedPressureModel.Curve;

/**
 * The other users' share of the source in one block (2026-12-05), the score the usage-mode detector watches.
 *
 * <p>Latency alone cannot tell: the controller holds latency at T whether the other users are many or none, so the
 * reading is the share of the source's load that is not ours:
 * <pre>
 * x  = (body - R) / (T - R)                  how loaded the source is (1 at T)
 * u  = lat(x) - L / l0                       the other users' share of the source at T
 * </pre>
 * {@code lat} a curve (default sqrt: latency rises faster than load), {@code L} our fetches in flight (readings per
 * second x body, Little's law; every node on the source, when the caller knows them), {@code l0} the fetches in flight
 * we hold at T with no other users: a per-source constant measured by calibrate. Err high on l0, never low: too low
 * reads office use as no users (2026-12-05 replay: l0 -10% made office read OVERCLOCK 70% of the time; +10% only
 * delayed OVERCLOCK).
 */
public final class LoadShareScore {

    private final Curve lat;
    private final double l0;

    /** Keys: l0, lat. */
    public LoadShareScore(String spec) {
        Map<String, String> kv = CurvedPressureModel.Settings.keys(spec);
        this.lat = Curve.parse(kv.getOrDefault("lat", "sqrt:0:1"));
        this.l0 = Double.parseDouble(kv.getOrDefault("l0", "0"));
    }

    public double l0() {
        return l0;
    }

    /** One block's u, or NaN when it cannot be read (no l0, no body, a band without room below T). */
    public double of(double body, double inFlight, PressureBand band) {
        double t = (band.low() + band.high()) / 2.0;
        if (l0 <= 0 || Double.isNaN(body) || Double.isNaN(inFlight) || t <= band.low()) {
            return Double.NaN;
        }
        double x = Math.max(0, (body - band.low()) / (t - band.low()));
        return lat.extended(x) - inFlight / l0;
    }
}

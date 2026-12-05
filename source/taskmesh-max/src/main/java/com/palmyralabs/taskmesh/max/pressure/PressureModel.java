package com.palmyralabs.taskmesh.max.pressure;

/**
 * Turns what a channel shows into a signed step of the thing it steers (2026-12-04): a partition's
 * allotment, or the node's pool ceiling. Pluggable; {@link CurvedPressureModel} is the one shipped.
 */
@FunctionalInterface
public interface PressureModel {

    /**
     * @param key     the partition, or {@code "*"} for a node-wide channel (a model keeping history keys it)
     * @param current the allotment (or ceiling) now
     * @return threads to add (positive), remove (negative), or 0
     */
    int step(String key, PressureView view, int current);

    /** The latency the model steers to in this band (default {@link PressureBand#target()}). */
    default double target(com.palmyralabs.taskmesh.api.PressureBand band) {
        return band.target();
    }

    /** The last growth share the model used for the key, for diagnostics (default 0). */
    default double lastShare(String key) {
        return 0;
    }

    /** The rule behind the key's last non-zero step, e.g. {@code cut:3-block}; null: the engine's cut/grow. */
    default String rule(String key) {
        return null;
    }

    /** The lane did not grant the key's last growth step: the model takes it back (2026-12-05). */
    default void refused(String key) {
    }


    /** Drops a key's history (a forgotten partition). */
    default void forget(String key) {
    }
}

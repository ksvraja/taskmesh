package com.palmyralabs.taskmesh.api;

/**
 * The application's say over a channel's band, per partition (2026-12-04), e.g. from its own
 * per-partition settings. Null means "use the configured band". Asked when a block closes, on the
 * thread that closed it: answer from memory.
 */
@FunctionalInterface
public interface PressureBands {

    /** No override: every band comes from configuration. */
    PressureBands NONE = (channel, partitionKey) -> null;

    /** @param partitionKey null for a node-wide channel */
    PressureBand band(int channel, String partitionKey);
}

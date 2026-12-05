package com.palmyralabs.taskmesh.api;

/**
 * Where a task reports how hard a shared resource is working (2026-12-04): an {@code int} per
 * operation, in a unit the application chooses (higher = more strain), on a numbered channel. A tier
 * that regulates from these readings keeps them inside each channel's {@link PressureBand}; elsewhere
 * they go to a no-op sink. Obtained from {@link TaskContext#pressure(int)}; cheap, call it per
 * operation.
 */
public interface Pressure {

    /** Discards every reading. */
    Pressure NONE = new Pressure() {
        @Override
        public void feedback(int value) {
        }

        @Override
        public void error(int value) {
        }

        @Override
        public void failure(int value) {
        }
    };

    /** The operation succeeded; {@code value} is its cost. */
    void feedback(int value);

    /**
     * The operation succeeded; {@code value} is its cost and {@code bytes} the size it moved (2026-12-05), so a
     * regulator can see how much of the cost follows size. Negative bytes: unknown.
     */
    default void feedback(int value, long bytes) {
        feedback(value);
    }

    /** The resource answered with an application error; {@code value} is the time it took. */
    void error(int value);

    /** The resource did not serve (5xx, timeout, unreachable); {@code value} is the time it took. */
    void failure(int value);
}

package com.palmyralabs.taskmesh.api;

/**
 * Receives every pressure reading of the node (2026-12-04). taskmesh-max's partitioned lane supplies
 * its own; an application may supply one (e.g. to feed a regulator of its own on a FIFO engine);
 * otherwise {@link #NONE}. Called on worker threads, once per operation: keep it cheap and never block.
 */
@FunctionalInterface
public interface PressureSink {

    /** Discards every reading. */
    PressureSink NONE = (task, channel, partitionKey, kind, value) -> { };

    /**
     * @param task         the task that took the reading (null when reported outside a task)
     * @param channel      the channel number
     * @param partitionKey the partition: the one the caller named, else the task's own (may be null)
     */
    void record(TaskRef task, int channel, String partitionKey, PressureKind kind, int value);

    /** A successful reading with the bytes it moved (2026-12-05; negative: unknown). */
    default void record(TaskRef task, int channel, String partitionKey, PressureKind kind, int value, long bytes) {
        record(task, channel, partitionKey, kind, value);
    }

    /** A {@link Pressure} that reports to this sink for one task, channel and partition. */
    default Pressure bind(TaskRef task, int channel, String partitionKey) {
        if (this == NONE) {
            return Pressure.NONE;
        }
        PressureSink sink = this;
        return new Pressure() {
            @Override
            public void feedback(int value) {
                sink.record(task, channel, partitionKey, PressureKind.FEEDBACK, value);
            }

            @Override
            public void feedback(int value, long bytes) {
                sink.record(task, channel, partitionKey, PressureKind.FEEDBACK, value, bytes);
            }

            @Override
            public void error(int value) {
                sink.record(task, channel, partitionKey, PressureKind.ERROR, value);
            }

            @Override
            public void failure(int value) {
                sink.record(task, channel, partitionKey, PressureKind.FAILURE, value);
            }
        };
    }
}

package com.palmyralabs.taskmesh.exception;

/**
 * Thrown by a processor that stopped its work on purpose, at a safe point (2026-12-02).
 *
 * <p>{@code yield = true} asks the engine to hand the unfinished task back as {@code YIELDED}:
 * no retry budget is consumed and no backoff applies, and any node may resume it once the
 * yielding node's reservation lapses. The engine honours the request only while it is itself
 * stopping or paused — the processor says it stopped safely, the engine confirms there is a
 * reason to hand the work back. An unconfirmed {@code yield = true} is an ordinary, charged
 * retry (and a warning), so a processor that yields by mistake cannot loop forever for free.
 *
 * <p>{@code yield = false}: interrupted, but treat it as an ordinary retry.
 */
public class TaskInterruptedException extends RuntimeException {

    private final boolean yield;

    public TaskInterruptedException(String message, boolean yield) {
        super(message);
        this.yield = yield;
    }

    /** Whether the processor asks for its unfinished work to be handed back without charge. */
    public boolean isYield() {
        return yield;
    }
}

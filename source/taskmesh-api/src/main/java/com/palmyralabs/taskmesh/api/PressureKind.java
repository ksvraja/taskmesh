package com.palmyralabs.taskmesh.api;

/** What a pressure reading says about the operation it measured (2026-12-04). */
public enum PressureKind {
    /** The operation succeeded; the value is its cost. */
    FEEDBACK,
    /** The resource answered, with an application error (bad item, not found). Counted, not failing. */
    ERROR,
    /** The resource did not serve (5xx, timeout, unreachable). Counts towards "failing". */
    FAILURE
}

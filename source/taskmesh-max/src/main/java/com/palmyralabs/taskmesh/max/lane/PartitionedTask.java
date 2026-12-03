package com.palmyralabs.taskmesh.max.lane;

import com.palmyralabs.taskmesh.api.TaskRef;

/**
 * A queued task with the partition it belongs to — what {@link PartitionedExecutionQueue} holds, so
 * it can route by partition without knowing what the task does.
 */
final class PartitionedTask implements Runnable {

    /** The bucket of tasks with no partition key (tiers other than taskmesh-max). */
    static final String NO_PARTITION = "";

    private final TaskRef taskRef;
    private final Runnable body;

    PartitionedTask(TaskRef taskRef, Runnable body) {
        this.taskRef = taskRef;
        this.body = body;
    }

    TaskRef taskRef() {
        return taskRef;
    }

    String partitionKey() {
        String key = taskRef.partitionKey();
        return key == null ? NO_PARTITION : key;
    }

    @Override
    public void run() {
        body.run();
    }

    @Override
    public String toString() {
        return "PartitionedTask[" + taskRef + "]";
    }
}

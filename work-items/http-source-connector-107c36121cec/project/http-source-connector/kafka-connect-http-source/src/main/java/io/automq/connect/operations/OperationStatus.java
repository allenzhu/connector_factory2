package io.automq.connect.operations;

import java.time.Duration;

public interface OperationStatus {
    public default boolean isComplete() {
        return this.state() != State.RUNNING;
    }

    public default boolean isFailed() {
        return this.state() == State.FAILED;
    }

    public default boolean isCancelled() {
        return this.state() == State.CANCELLED;
    }

    public default boolean isSuccess() {
        return this.state() == State.SUCCESS;
    }

    public default boolean isRunning() {
        return this.state() == State.RUNNING;
    }

    public State state();

    public String statusMessage();

    public Exception failureError();

    public default boolean isRetriable() {
        return this.retryDelay() != null;
    }

    public Duration retryDelay();

    public int recordCount();

    public int skippedCount();

    public static enum State {
        NOT_STARTED,
        RUNNING,
        SUCCESS,
        FAILED,
        CANCELLED;
    }
}

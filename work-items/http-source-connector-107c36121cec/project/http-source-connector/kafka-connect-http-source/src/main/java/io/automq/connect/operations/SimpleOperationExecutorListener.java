package io.automq.connect.operations;

import org.apache.kafka.connect.source.SourceRecord;

public class SimpleOperationExecutorListener<
                OperationT extends Operation<? extends OperationContext<?>>>
        implements OperationExecutorListener<OperationT> {
    private long submitted;
    private long enqueued;
    private long started;
    private long succeeded;
    private long failed;
    private long cancelled;
    private long recordsSent;
    private long recordsReturned;
    private State state = State.RUNNING;

    @Override
    public void operationSubmitted(OperationT operation) {
        ++this.submitted;
    }

    @Override
    public void operationEnqueued(OperationT operation) {
        ++this.enqueued;
    }

    @Override
    public void operationStarted(OperationT operation) {
        ++this.started;
    }

    @Override
    public void operationSucceeded(OperationT operation, int numRecords) {
        ++this.succeeded;
    }

    @Override
    public void operationFailed(OperationT operation, Exception error) {
        ++this.failed;
    }

    @Override
    public void operationCancelled(OperationT operation) {
        ++this.cancelled;
    }

    @Override
    public void recordSent(SourceRecord record) {
        ++this.recordsSent;
    }

    @Override
    public void executorStopping() {
        this.state = State.STOPPING;
    }

    @Override
    public void executorStopped() {
        this.state = State.STOPPED;
    }

    public State executorState() {
        return this.state;
    }

    public long succeededOperationCount() {
        return this.succeeded;
    }

    public long failedOperationCount() {
        return this.failed;
    }

    public long cancelledOperationCount() {
        return this.cancelled;
    }

    public long completedOperationCount() {
        return this.succeededOperationCount()
                + this.failedOperationCount()
                + this.cancelledOperationCount();
    }

    public long submittedOperationCount() {
        return this.submitted;
    }

    public long enqueuedOperationCount() {
        return this.enqueued - this.started;
    }

    public long runningOperationCount() {
        return this.started - this.completedOperationCount();
    }

    public long recordsSent() {
        return this.recordsSent;
    }

    @Override
    public void recordsReturned(int count) {
        this.recordsReturned += (long) count;
    }

    public long recordsReturned() {
        return this.recordsReturned;
    }

    public long recordsBuffered() {
        return this.recordsSent() - this.recordsReturned();
    }

    public String toString() {
        return String.format(
                "State:%s: %d submitted, %d enqueued, %d running, %d succeeded, %d failed, %d"
                    + " cancelled; %d sent, %d buffered, %d returned",
                this.state.name().toLowerCase(),
                this.submittedOperationCount(),
                this.enqueuedOperationCount(),
                this.runningOperationCount(),
                this.succeededOperationCount(),
                this.failedOperationCount(),
                this.cancelledOperationCount(),
                this.recordsSent(),
                this.recordsBuffered(),
                this.recordsReturned());
    }

    public static enum State {
        RUNNING,
        STOPPING,
        STOPPED;
    }
}

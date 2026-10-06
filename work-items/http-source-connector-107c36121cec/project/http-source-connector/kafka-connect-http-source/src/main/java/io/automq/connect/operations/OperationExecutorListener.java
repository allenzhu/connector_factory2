package io.automq.connect.operations;

import org.apache.kafka.connect.source.SourceRecord;

public interface OperationExecutorListener<
        OperationT extends Operation<? extends OperationContext<?>>> {
    public default void operationSubmitted(OperationT operation) {}

    public default void operationEnqueued(OperationT operation) {}

    public default void operationStarted(OperationT operation) {}

    public default void operationSucceeded(OperationT operation, int numRecords) {}

    public default void operationFailed(OperationT operation, Exception error) {}

    public default void operationCancelled(OperationT operation) {}

    public default void recordSent(SourceRecord record) {}

    public default void recordsReturned(int count) {}

    public default void executorStopping() {}

    public default void executorStopped() {}

    public default OperationExecutorListener<OperationT> and(
            final OperationExecutorListener<OperationT> listener) {
        final OperationExecutorListener thisListener = this;
        if (listener == null) {
            return thisListener;
        }
        return new OperationExecutorListener<OperationT>() {

            @Override
            public void operationSubmitted(OperationT operation) {
                thisListener.operationSubmitted(operation);
                listener.operationSubmitted(operation);
            }

            @Override
            public void operationEnqueued(OperationT operation) {
                thisListener.operationEnqueued(operation);
                listener.operationEnqueued(operation);
            }

            @Override
            public void operationStarted(OperationT operation) {
                thisListener.operationStarted(operation);
                listener.operationStarted(operation);
            }

            @Override
            public void operationSucceeded(OperationT operation, int numRecords) {
                thisListener.operationSucceeded(operation, numRecords);
                listener.operationSucceeded(operation, numRecords);
            }

            @Override
            public void operationFailed(OperationT operation, Exception error) {
                thisListener.operationFailed(operation, error);
                listener.operationFailed(operation, error);
            }

            @Override
            public void operationCancelled(OperationT operation) {
                thisListener.operationCancelled(operation);
                listener.operationCancelled(operation);
            }

            @Override
            public void recordSent(SourceRecord record) {
                thisListener.recordSent(record);
                listener.recordSent(record);
            }

            @Override
            public void recordsReturned(int count) {
                thisListener.recordsReturned(count);
                listener.recordsReturned(count);
            }

            @Override
            public void executorStopping() {
                thisListener.executorStopping();
                listener.executorStopping();
            }

            @Override
            public void executorStopped() {
                thisListener.executorStopped();
                listener.executorStopped();
            }
        };
    }
}

package io.automq.connect.aws.redshift.jdbc.util;

import org.apache.kafka.connect.errors.ConnectException;

import java.time.Duration;
import java.util.function.BooleanSupplier;

public interface RecordDestination<RecordT> {
    boolean isRunning();

    void send(RecordT record);

    boolean send(RecordT record, Duration timeout) throws InterruptedException;

    void failWith(Throwable failure);

    default RecordDestination<RecordT> withCancellationCondition(BooleanSupplier isRunning) {
        return this.withAdditionalRunningCondition(() -> !isRunning.getAsBoolean());
    }

    default RecordDestination<RecordT> withAdditionalRunningCondition(
        final BooleanSupplier isRunning) {
        final RecordDestination<RecordT> original = this;
        return new RecordDestination<RecordT>() {
            @Override
            public boolean isRunning() {
                return original.isRunning() && isRunning.getAsBoolean();
            }

            @Override
            public void send(RecordT record) {
                original.send(record);
            }

            @Override
            public boolean send(RecordT record, Duration timeout) throws InterruptedException {
                return original.send(record, timeout);
            }

            @Override
            public void failWith(Throwable failure) {
                original.failWith(failure);
            }
        };
    }

    public static class DestinationClosedException extends ConnectException {
        public DestinationClosedException() {
            super("SourceRecordQueue has been stopped");
        }
    }
}

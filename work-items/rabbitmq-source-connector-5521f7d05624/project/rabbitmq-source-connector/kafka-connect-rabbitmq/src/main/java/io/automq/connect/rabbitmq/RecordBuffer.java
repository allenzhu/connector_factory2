package io.automq.connect.rabbitmq;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.connect.source.SourceRecord;

/** Bounded-batch view over asynchronously delivered source records. */
final class RecordBuffer {
    private final BlockingQueue<SourceRecord> records = new LinkedBlockingQueue<>();
    private final int batchSize;
    private final long emptyWaitMs;

    RecordBuffer(int batchSize, long emptyWaitMs) {
        this.batchSize = batchSize;
        this.emptyWaitMs = emptyWaitMs;
    }

    void add(SourceRecord record) {
        records.add(record);
    }

    List<SourceRecord> getBatch() throws InterruptedException {
        SourceRecord first = records.poll(emptyWaitMs, TimeUnit.MILLISECONDS);
        if (first == null) {
            return List.of();
        }
        List<SourceRecord> batch = new ArrayList<>(batchSize);
        batch.add(first);
        records.drainTo(batch, batchSize - 1);
        return batch;
    }

    void clear() {
        records.clear();
    }
}

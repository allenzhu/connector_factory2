package io.automq.connect.storage.format;

import org.apache.kafka.connect.sink.SinkRecord;

import java.io.Closeable;

/** Storage specific RecordWriter. */
public interface RecordWriter extends Closeable {
    /**
     * Write a record to storage.
     *
     * @param record the record to persist.
     */
    void write(SinkRecord record);

    /** Close this writer. */
    void close();

    /**
     * Flush writer's data and commit the records in Kafka. Optionally, this operation might also
     * close the writer.
     */
    void commit();
}

package io.automq.connect.s3.format;

import static io.automq.connect.s3.util.S3ErrorUtils.throwConnectException;

import io.automq.connect.s3.storage.IORecordWriter;
import io.automq.connect.storage.format.RecordWriter;

import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Wrapper class which may convert an IOException to either a ConnectException or a
 * RetriableException depending upon whether the exception is "retriable" as determined within
 * `throwConnectException()`.
 */
public class S3RetriableRecordWriter implements RecordWriter {

    private static final Logger log = LoggerFactory.getLogger(S3RetriableRecordWriter.class);
    private final IORecordWriter writer;

    public S3RetriableRecordWriter(IORecordWriter writer) {
        if (writer == null) {
            log.debug("S3 Retriable record writer was passed a null writer (IORecordWriter)");
            throw new NullPointerException(
                    "S3 Retriable record writer was passed a null writer (IORecordWriter)");
        }
        this.writer = writer;
    }

    @Override
    public void write(SinkRecord sinkRecord) {
        try {
            writer.write(sinkRecord);
        } catch (IOException e) {
            throwConnectException(e);
        }
    }

    @Override
    public void commit() {
        try {
            writer.commit();
        } catch (IOException e) {
            throwConnectException(e);
        }
    }

    @Override
    public void close() {
        try {
            writer.close();
        } catch (IOException e) {
            throwConnectException(e);
        }
    }
}

package io.automq.connect.s3.shaded.format;

import io.automq.connect.s3.shaded.storage.IORecordWriter;
import io.automq.connect.s3.shaded.util.S3ErrorUtils;
import io.automq.connect.storage.format.RecordWriter;
import java.io.IOException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
            this.writer.write(sinkRecord);
        } catch (IOException e) {
            S3ErrorUtils.throwConnectException(e);
        }
    }

    @Override
    public void commit() {
        try {
            this.writer.commit();
        } catch (IOException e) {
            S3ErrorUtils.throwConnectException(e);
        }
    }

    @Override
    public void close() {
        try {
            this.writer.close();
        } catch (IOException e) {
            S3ErrorUtils.throwConnectException(e);
        }
    }
}

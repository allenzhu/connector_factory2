package io.automq.connect.databricks.deltalake;

import io.automq.connect.s3.shaded.S3SinkTask;
import org.apache.kafka.connect.sink.SinkTaskContext;

public class S3SinkTaskHelper extends S3SinkTask {
    public S3SinkTaskHelper(SinkTaskContext context) {
        this.context = context;
    }
}

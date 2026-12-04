package io.automq.connect.http;

import io.automq.connect.http.config.HttpSinkConfig;
import io.automq.connect.http.writer.HttpWriter;
import io.automq.connect.http.writer.HttpWriterImpl;
import io.automq.connect.reporter.Reporter;
import io.automq.connect.utils.Version;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collection;
import java.util.Map;

public class HttpSinkTask extends SinkTask {
    private static final Logger log = LoggerFactory.getLogger(HttpSinkTask.class);
    private final Reporter reporter;
    private HttpSinkConfig config;
    HttpWriter writer;

    public HttpSinkTask(Reporter reporter, HttpSinkConfig config) {
        this.reporter = reporter;
        this.config = config;
    }

    public HttpSinkTask() {
        this.reporter = new Reporter();
    }

    public void start(Map<String, String> props) {
        log.info("Starting HttpSinkTask");
        Log4jLoggingFilter.addLoggingFilter();
        this.config = new HttpSinkConfig(props);
        this.reporter.configure(this.config.reporterConfig());
        try {
            this.writer = new HttpWriterImpl(this.config, this.reporter);
        } catch (IOException e) {
            throw new ConnectException("Unable to create HTTP Writer", (Throwable) e);
        }
    }

    public void put(Collection<SinkRecord> records) {
        if (!records.isEmpty()) {
            this.writer.write(records);
        }
    }

    public void flush(Map<TopicPartition, OffsetAndMetadata> map) {
    }

    public void stop() {
        log.info("Stopping HttpSinkTask");
        if (this.reporter != null) {
            this.reporter.close();
        }
    }

    public String version() {
        return Version.forClass(((Object) ((Object) this)).getClass());
    }
}

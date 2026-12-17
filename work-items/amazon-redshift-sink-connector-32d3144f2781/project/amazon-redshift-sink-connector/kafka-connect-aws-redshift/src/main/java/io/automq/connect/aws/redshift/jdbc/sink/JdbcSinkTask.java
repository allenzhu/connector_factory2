package io.automq.connect.aws.redshift.jdbc.sink;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialects;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;
import io.automq.connect.aws.redshift.jdbc.util.Version;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.ErrantRecordReporter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;

public class JdbcSinkTask extends SinkTask {
    private static final Logger log = LoggerFactory.getLogger(JdbcSinkTask.class);
    ErrantRecordReporter reporter;
    DatabaseDialect dialect;
    JdbcSinkConfig config;
    JdbcDbWriter writer;
    int remainingRetries;

    public void start(Map<String, String> props) {
        log.info("Starting JDBC Sink task");
        this.config = new JdbcSinkConfig(props);
        this.initWriter();
        this.remainingRetries = this.config.maxRetries;

        try {
            this.reporter = this.context.errantRecordReporter();
        } catch (NoClassDefFoundError | NoSuchMethodError ignored) {
            this.reporter = null;
        }
    }

    void initWriter() {
        log.info("Initializing JDBC writer");
        if (this.config.dialectName != null && !this.config.dialectName.trim().isEmpty()) {
            this.dialect = DatabaseDialects.create(this.config.dialectName, this.config);
        } else {
            this.dialect = DatabaseDialects.findBestFor(this.config.connectionUrl, this.config);
        }

        DbStructure dbStructure = new DbStructure(this.dialect);
        log.info(
            "Initializing writer using SQL dialect: {}",
            this.dialect.getClass().getSimpleName());
        this.writer = new JdbcDbWriter(this.config, this.dialect, dbStructure);
        log.info("JDBC writer initialized");
    }

    public void put(Collection<SinkRecord> records) {
        if (!records.isEmpty()) {
            SinkRecord first = records.iterator().next();
            int recordsCount = records.size();
            log.debug(
                "Received {} records. First record kafka coordinates:({}-{}-{}). Writing them"
                    + " to the database...",
                new Object[]{
                    recordsCount, first.topic(), first.kafkaPartition(), first.kafkaOffset()
                    });

            try {
                this.writer.write(records);
                log.info("Successfully wrote {} records.", recordsCount);
            } catch (TableAlterOrCreateException failure) {
                if (this.reporter == null) {
                    log.error("Unable to create or alter table", failure);
                    throw failure;
                }

                this.unrollAndRetry(records);
            } catch (SQLException failure) {
                SQLException loggedException = LogUtil.redactSensitiveData(failure);
                log.warn(
                    "Write of {} records failed, remainingRetries={}",
                    records.size(),
                    this.remainingRetries,
                    loggedException);
                SQLException sqlAllMessagesException =
                    this.getAllMessagesException(loggedException);
                if (this.remainingRetries > 0) {
                    this.writer.closeQuietly();
                    this.initWriter();
                    this.remainingRetries--;
                    this.context.timeout(this.config.retryBackoffMs);
                    log.debug("JDBC write failed", sqlAllMessagesException);
                    throw new RetriableException(sqlAllMessagesException);
                }

                if (this.reporter == null) {
                    log.error(
                        "Failing task after exhausting retries for {} records",
                        recordsCount,
                        loggedException);

                    throw new ConnectException(sqlAllMessagesException);
                }

                this.unrollAndRetry(records);
            }

            this.remainingRetries = this.config.maxRetries;
        }
    }

    private void unrollAndRetry(Collection<SinkRecord> records) {
        this.writer.closeQuietly();
        this.initWriter();
        log.warn("Retrying write operation for {} records.", records.size());

        for (SinkRecord record : records) {
            try {
                this.writer.write(Collections.singletonList(record));
            } catch (TableAlterOrCreateException failure) {
                log.debug("Unable to create or alter table", failure);
                this.reporter.report(record, failure);
                this.writer.closeQuietly();
            } catch (SQLException failure) {
                SQLException sqlAllMessagesException =
                    this.getAllMessagesException(LogUtil.redactSensitiveData(failure));
                log.debug("JDBC write failed", sqlAllMessagesException);
                this.reporter.report(record, sqlAllMessagesException);
                this.writer.closeQuietly();
            }
        }
    }

    private SQLException getAllMessagesException(SQLException sqle) {
        StringBuilder messages = new StringBuilder("Exception chain:").append(System.lineSeparator());
        for (Throwable cause : sqle) {
            messages.append(cause).append(System.lineSeparator());
        }
        SQLException chain = new SQLException(messages.toString(), sqle.getSQLState(), sqle.getErrorCode(), sqle);
        chain.setNextException(sqle);
        return chain;
    }

    public void flush(Map<TopicPartition, OffsetAndMetadata> map) {
    }

    public void stop() {
        log.info("Stopping task");

        try {
            this.writer.closeQuietly();
        } finally {
            try {
                if (this.dialect != null) {
                    this.dialect.close();
                }
            } catch (Throwable failure) {
                log.warn("Error closing the {} dialect", this.dialect.name(), LogUtil.redactSensitiveData(failure));
            } finally {
                this.dialect = null;
            }
        }
    }

    public String version() {
        return Version.getVersion();
    }
}

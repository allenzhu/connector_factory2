package io.automq.connect.aws.redshift.jdbc.source;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.util.CachedConnectionProvider;
import io.automq.connect.aws.redshift.jdbc.util.RecordDestination;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.sql.SQLNonTransientException;
import java.time.Duration;
import java.util.PriorityQueue;

public class TableQuerierProcessor {
    private static final Logger log = LoggerFactory.getLogger(TableQuerierProcessor.class);
    private final JdbcSourceTaskConfig config;
    private final Time time;
    private final PriorityQueue<TableQuerier> tableQueue;
    private CachedConnectionProvider cachedConnectionProvider;
    private final int maxRetriesPerQuerier;
    private final Duration timeout = Duration.ofSeconds(90L);

    public TableQuerierProcessor(
        JdbcSourceTaskConfig config,
        Time time,
        PriorityQueue<TableQuerier> tableQueue,
        CachedConnectionProvider cachedConnectionProvider,
        DatabaseDialect dialect) {
        this.config = config;
        this.time = time;
        this.tableQueue = tableQueue;
        this.cachedConnectionProvider = cachedConnectionProvider;
        this.maxRetriesPerQuerier = config.getInt("query.retry.attempts");
    }

    public long process(RecordDestination<SourceRecord> destination) {
        if (!this.isReadyToProcess()) {
            return 0L;
        } else {
            while (destination.isRunning() && !this.tableQueue.isEmpty()) {
                TableQuerier querier = this.tableQueue.peek();
                if (!querier.querying()) {
                    long nextUpdate =
                        querier.getLastUpdate()
                            + this.config.getInt("poll.interval.ms").intValue();
                    long now = this.time.milliseconds();
                    long sleepMs = Math.min(nextUpdate - now, 100L);
                    if (sleepMs > 0L) {
                        log.trace("Waiting {} ms to poll {} next", sleepMs, querier.toString());
                        this.time.sleep(sleepMs);
                        continue;
                    }
                }

                if (!destination.isRunning()) {
                    break;
                }

                try {
                    this.processQuerier(destination, querier);
                } catch (SQLNonTransientException failure) {
                    this.handleNonTransientException(destination, querier, failure);
                    return 0L;
                } catch (SQLException failure) {
                    this.handleSqlException(destination, querier, failure);
                    if (this.maxRetriesPerQuerier > 0
                        && querier.getAttemptedRetryCount() >= this.maxRetriesPerQuerier) {
                        return 0L;
                    }
                } catch (InterruptedException failure) {
                    this.handleInterruptedException(querier, failure);
                    return 0L;
                } catch (Throwable failure) {
                    this.handleThrowable(destination, querier, failure);
                    return 0L;
                }
            }

            log.info("Task has been stopped, exiting the processor");
            return 0L;
        }
    }

    private boolean isReadyToProcess() {
        Boolean tablesFetched = this.config.getBoolean("tables.fetched");
        String query = this.config.getString("query");
        return !query.isEmpty() || tablesFetched;
    }

    private void processQuerier(RecordDestination<SourceRecord> destination, TableQuerier querier)
        throws SQLException, InterruptedException {
        log.debug("Checking for next block of results from {}", querier.toString());
        querier.maybeStartQuery(this.cachedConnectionProvider.getConnection());
        int numPolledRecords = 0;

        while (destination.isRunning() && querier.next()) {
            try {
                numPolledRecords++;
                this.sendToQueue(destination, querier.extractRecord());
            } catch (RecordDestination.DestinationClosedException ignored) {
                log.error("Destination was closed, exiting");
                return;
            } catch (InterruptedException failure) {
                log.error(
                    "Interrupted while waiting to send to destination, exiting. Exception: ",
                    failure);
                throw failure;
            }
        }

        querier.resetRetryCount();
        this.resetAndRequeueHead(querier, false);
        if (numPolledRecords == 0) {
            log.trace("No updates for {}", querier.toString());
        } else {
            log.debug("Enqueued {} records for {}", numPolledRecords, querier);
        }
    }

    private void handleNonTransientException(
        RecordDestination<SourceRecord> destination,
        TableQuerier querier,
        SQLNonTransientException sqle) {
        log.error("Non-transient SQL exception while running query for table: {}", querier, sqle);
        this.resetAndRequeueHead(querier, true);
        destination.failWith(new ConnectException(sqle));
    }

    private void handleSqlException(
        RecordDestination<SourceRecord> destination, TableQuerier querier, SQLException sqle) {
        log.error(
            "SQL exception while running query for table: {}. Attempting retry {} of {}"
                + " attempts.",
            new Object[]{
                querier, querier.getAttemptedRetryCount() + 1, this.maxRetriesPerQuerier, sqle
                });
        this.resetAndRequeueHead(querier, false);
        if (this.maxRetriesPerQuerier > 0
            && querier.getAttemptedRetryCount() >= this.maxRetriesPerQuerier) {
            destination.failWith(new ConnectException("Failed to Query table after retries", sqle));
        } else {
            querier.incrementRetryCount();
        }
    }

    private void handleInterruptedException(TableQuerier querier, InterruptedException e) {
        this.resetAndRequeueHead(querier, true);
        Thread.currentThread().interrupt();
    }

    private void handleThrowable(
        RecordDestination<SourceRecord> destination, TableQuerier querier, Throwable t) {
        log.error("Failed to run query for table: {}", querier, t);
        this.resetAndRequeueHead(querier, true);
        destination.failWith(new ConnectException("Error while processing table querier", t));
    }

    private void sendToQueue(RecordDestination<SourceRecord> destination, SourceRecord sourceRecord)
        throws RecordDestination.DestinationClosedException, InterruptedException {
        while (!destination.send(sourceRecord, this.timeout)) {
            log.warn("Unable to add record to eventQueue within {} s; retrying", this.timeout);
        }
    }

    public void shutdown() {
        while (!this.tableQueue.isEmpty()) {
            TableQuerier querier = this.tableQueue.peek();
            if (querier != null) {
                this.resetAndRequeueHead(querier, true);
            }
        }
    }

    private synchronized void resetAndRequeueHead(TableQuerier expectedHead, boolean resetOffset) {
        log.debug("Resetting querier {}", expectedHead.toString());
        TableQuerier removedQuerier = this.tableQueue.poll();

        assert removedQuerier == expectedHead;

        expectedHead.reset(this.time.milliseconds(), resetOffset);
        if (!resetOffset) {
            this.tableQueue.add(expectedHead);
        }
    }
}

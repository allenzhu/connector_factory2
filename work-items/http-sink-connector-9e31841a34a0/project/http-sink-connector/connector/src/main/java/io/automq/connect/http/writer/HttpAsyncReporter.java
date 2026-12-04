package io.automq.connect.http.writer;

import com.google.common.util.concurrent.Futures;

import io.automq.connect.http.config.BehaviorOnError;
import io.automq.connect.http.config.ReportErrorAs;
import io.automq.connect.http.exception.ReportingFailureException;
import io.automq.connect.http.exception.RequestFailureException;
import io.automq.connect.reporter.Reporter;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;

class HttpAsyncReporter implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(HttpAsyncReporter.class);
    private final Reporter reporter;
    private final ReportErrorAs reportErrorAs;
    private final BehaviorOnError behaviorOnError;
    private final List<Future<RecordMetadata>> successFutures =
            new ArrayList<Future<RecordMetadata>>();
    private final List<Future<RecordMetadata>> failureFutures =
            new ArrayList<Future<RecordMetadata>>();

    public HttpAsyncReporter(
            ReportErrorAs reportErrorAs, BehaviorOnError behaviorOnError, Reporter reporter) {
        this.behaviorOnError = behaviorOnError;
        this.reporter = reporter;
        this.reportErrorAs = reportErrorAs;
    }

    @Override
    public void close() {
        this.awaitAllFutures();
    }

    private void awaitAllFutures() {
        this.awaitAllFutures(
                this.successFutures,
                "Error while logging response for successfully sent requests via"
                        + " connect-reporter.");
        this.awaitAllFutures(
                this.failureFutures, "Failure while reporting errors for HTTP requests");
    }

    private void awaitAllFutures(List<Future<RecordMetadata>> futures, String errorMsg) {
        for (Future<RecordMetadata> future : futures) {
            try {
                future.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ReportingFailureException(
                        "Interrupted while awaiting for reporter futures", e);
            } catch (ExecutionException e) {
                if (this.behaviorOnError == BehaviorOnError.FAIL) {
                    throw new ReportingFailureException(errorMsg, e);
                }
                if (this.behaviorOnError != BehaviorOnError.LOG) continue;
                log.warn(errorMsg, (Throwable) e);
            }
        }
    }

    void reportSuccess(List<SinkRecord> records, String responseContent) {
        this.successFutures.addAll(
                this.reportRecords(
                        records,
                        record ->
                                this.reporter.reportResult(
                                        record, Schema.STRING_SCHEMA, (Object) responseContent)));
    }

    private List<Future<RecordMetadata>> reportRecords(
            List<SinkRecord> records, Function<SinkRecord, Future<RecordMetadata>> processor) {
        return records.stream()
                .map(
                        record -> {
                            try {
                                return processor.apply(record);
                            } catch (Exception e) {
                                return Futures.<RecordMetadata>immediateFailedFuture(e);
                            }
                        })
                .collect(Collectors.toList());
    }

    void reportFailedDeleteOperation(SinkRecord record, RequestFailureException ex) {
        this.reportFailedRecords(
                Collections.singletonList(record),
                ex,
                "Retry time lapsed, unable to process DELETE request.");
    }

    void reportFailedBatchRequest(List<SinkRecord> records, RequestFailureException ex) {
        this.reportFailedRecords(records, ex, "Retry time lapsed, unable to process HTTP request.");
    }

    private void reportFailedRecords(
            List<SinkRecord> records, RequestFailureException ex, String failureMessage) {
        this.failureFutures.addAll(
                this.reportRecords(
                        records,
                        record -> {
                            String errorString = failureMessage + " " + ex.getMessage();
                            return this.reportErrantRecord((SinkRecord) record, ex, errorString);
                        }));
    }

    private Future<RecordMetadata> reportErrantRecord(
            SinkRecord record, RequestFailureException ex, String errorString) {
        Map<String, String> headers = this.generateErrorRecordHeaders(ex);
        String value =
                this.reportErrorAs == ReportErrorAs.HTTP_RESPONSE
                        ? ex.responseContent()
                        : errorString;
        return this.reporter.reportError(record, headers, Schema.STRING_SCHEMA, (Object) value);
    }

    private Map<String, String> generateErrorRecordHeaders(RequestFailureException ex) {
        HashMap<String, String> userHeaders = new HashMap<String, String>();
        userHeaders.put("url", ex.url());
        if (ex.showPayload().booleanValue()) {
            userHeaders.put("payload", ex.payload());
        }
        userHeaders.put(
                "status_code", ex.statusCode() != null ? String.valueOf(ex.statusCode()) : null);
        userHeaders.put("reason_phrase", ex.reasonPhrase());
        userHeaders.put("response_content", ex.responseContent());
        userHeaders.put("error_message", ex.errorMessage());
        if (ex.exception() != null) {
            StringWriter sw = new StringWriter();
            ex.printStackTrace(new PrintWriter(sw));
            userHeaders.put("exception", sw.toString());
        } else {
            userHeaders.put("exception", null);
        }
        return userHeaders;
    }
}

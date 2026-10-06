package io.automq.connect.operations;

import io.automq.connect.utils.Strings;

import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.TimeUnit;

public class OperationResult<ContextT extends OperationContext> implements OperationStatus {
    private static final Logger log = LoggerFactory.getLogger(OperationResult.class);
    private final ContextT context;
    private final RecordFilter recordFilter;
    private final SortedSet<String> nextPageUrls = new ConcurrentSkipListSet<String>();
    private volatile Exception error;
    private volatile String message = "Operation has not been started";
    private volatile OperationStatus.State state = OperationStatus.State.RUNNING;
    private volatile Duration retryDelay = null;
    private volatile int recordCount = 0;
    private volatile int skippedCount = 0;
    private volatile Map<String, ?> lastOffsets;

    public OperationResult(
            ContextT context, Map<String, ?> initialOffset, RecordFilter recordFilter) {
        Objects.requireNonNull(context);
        Objects.requireNonNull(initialOffset);
        this.context = context;
        this.lastOffsets = initialOffset;
        this.recordFilter = recordFilter != null ? recordFilter : record -> true;
    }

    public ContextT context() {
        return this.context;
    }

    public synchronized void start() {
        this.setState(OperationStatus.State.RUNNING, "Operation has been started");
    }

    public boolean enqueueRecord(SourceRecord record) throws InterruptedException {
        if (record == null) {
            return false;
        }
        if (!this.recordFilter.accept(record)) {
            this.afterSkippingRecord(record);
            return false;
        }
        ((OperationContext) this.context()).send(record);
        this.afterEnqueuingRecord(record);
        return true;
    }

    public boolean enqueueRecord(SourceRecord record, long timeout, TimeUnit unit)
            throws InterruptedException {
        if (record == null) {
            return false;
        }
        if (!this.recordFilter.accept(record)) {
            this.afterSkippingRecord(record);
            return false;
        }
        boolean success = ((OperationContext) this.context()).send(record, timeout, unit);
        if (!success) {
            return false;
        }
        this.afterEnqueuingRecord(record);
        return true;
    }

    public void setNextPageUrl(String url) {
        if (url != null) {
            this.nextPageUrls.add(url);
        }
    }

    public SortedSet<String> nextPageUrls() {
        return this.nextPageUrls;
    }

    public String nextPageUrl() {
        SortedSet<String> urls = this.nextPageUrls();
        return urls.isEmpty() ? null : (String) this.nextPageUrls.iterator().next();
    }

    public synchronized void succeed(String message) {
        log.debug("Succeed: {}", (Object) this);
        this.setState(
                OperationStatus.State.SUCCESS,
                Strings.isNotBlank((String) message)
                        ? message
                        : "Operation completed successfully");
    }

    public synchronized void cancel() {
        log.debug("Cancel:  {}", (Object) this);
        this.setState(OperationStatus.State.CANCELLED, "Operation was cancelled");
    }

    public synchronized void fail(Exception e) {
        Objects.requireNonNull(e);
        log.debug("Error:   {}, reason: {}", new Object[] {this, e.getMessage(), e});
        this.setState(OperationStatus.State.FAILED, e.getMessage());
        this.error = e;
    }

    public synchronized void failAndRetryAfter(String reason, long delayMillis) {
        this.setState(
                OperationStatus.State.FAILED,
                Strings.isNotBlank((String) reason)
                        ? reason
                        : "Operation failed and will be retried");
        this.retryDelay = Duration.ofMillis(delayMillis);
    }

    @Override
    public synchronized OperationStatus.State state() {
        return this.state;
    }

    @Override
    public synchronized String statusMessage() {
        return this.message;
    }

    @Override
    public synchronized Exception failureError() {
        return this.error;
    }

    @Override
    public synchronized Duration retryDelay() {
        return this.retryDelay;
    }

    @Override
    public int recordCount() {
        return this.recordCount;
    }

    @Override
    public int skippedCount() {
        return this.skippedCount;
    }

    public Map<String, ?> offsetFromLastRecord() {
        return this.lastOffsets;
    }

    protected void afterSkippingRecord(SourceRecord record) {
        ++this.skippedCount;
    }

    protected void afterEnqueuingRecord(SourceRecord record) {
        this.lastOffsets = record.sourceOffset();
        ++this.recordCount;
    }

    protected void setState(OperationStatus.State state, String message) {
        assert (state != null);
        assert (message != null);
        switch (state) {
            case RUNNING:
                {
                    if (this.state == OperationStatus.State.NOT_STARTED) break;
                }
            case FAILED:
            case CANCELLED:
            case SUCCESS:
                {
                    if (this.state == OperationStatus.State.RUNNING) break;
                }
            default:
                {
                    throw new IllegalStateException(
                            String.format(
                                    "New %s not compatible with current state %s",
                                    new Object[] {state, this.state}));
                }
        }
        this.state = state;
        this.message = message;
    }

    @FunctionalInterface
    public static interface RecordFilter {
        public boolean accept(SourceRecord var1);
    }
}

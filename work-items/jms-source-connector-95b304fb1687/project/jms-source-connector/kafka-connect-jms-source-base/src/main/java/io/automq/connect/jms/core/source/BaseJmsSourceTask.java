package io.automq.connect.jms.core.source;

import io.automq.connect.utils.retry.BackoffPolicies;
import io.automq.connect.utils.retry.RetryCondition;
import io.automq.connect.utils.retry.RetryPolicy;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.Charset;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import javax.jms.BytesMessage;
import javax.jms.ConnectionFactory;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.TextMessage;

public abstract class BaseJmsSourceTask<C extends BaseJmsSourceConnectorConfig> extends AbstractJmsSourceTask<C> {
    private static final long JMS_RECV_SHORT_DURATION_MS = 10L;
    static final Logger LOG = LoggerFactory.getLogger(BaseJmsSourceTask.class);
    public JmsClientHelper<C> clientHelper;
    public RecordConverter converter;
    public final AtomicReference<Throwable> commitException = new AtomicReference<>(null);
    protected C config;
    private String connectorName;
    private String taskId;
    private String connectorNameAndTaskId;
    private ConnectionFactory connectionFactory;
    private int batchSize;
    private int maxPending;
    private long maxPollDuration;
    private RetryPolicy retryPolicy;
    private RetryCondition retryCondition;
    private long duration;
    private final Time clock = Time.SYSTEM;
    private final Lock pendingCommitsLock = new ReentrantLock();
    private final Condition pendingCommits = this.pendingCommitsLock.newCondition();
    protected final AtomicLong numProduced = new AtomicLong();
    protected final AtomicBoolean waitForAllPendingToCommit = new AtomicBoolean();
    protected final AtomicBoolean nextRecordStartsNewBatch = new AtomicBoolean();
    protected final AtomicBoolean cleanupAfterConnectionReset = new AtomicBoolean();
    protected ConcurrentMap<String, JmsSourceRecord> pendingMessages =
            new ConcurrentHashMap<String, JmsSourceRecord>();
    private static final long KAFKA_MESSAGE_SIZE_LIMIT = 0x800000L;
    private static final long METADATA_BUFFER = 10240L;
    public Charset charset;

    @Override
    protected abstract C config(Map<String, String> var1);

    public void start(Map<String, String> settings) {
        this.connectorName = settings.get("name");
        this.taskId = settings.get("task.jms.id");
        this.connectorNameAndTaskId = String.format("%s-%s", this.connectorName, this.taskId);
        LOG.trace("{} start()", (Object) this);
        this.config = this.config(settings);
        this.converter = this.converter();
        this.connectionFactory = this.connectionFactory();
        this.clientHelper =
                this.newJmsClientHelper(this.connectionFactory, this.connectorNameAndTaskId);
        this.batchSize = ((BaseJmsConnectorConfig) ((Object) this.config)).batchSize();
        this.maxPending = ((BaseJmsConnectorConfig) ((Object) this.config)).maxPending();
        this.maxPollDuration = ((BaseJmsConnectorConfig) ((Object) this.config)).maxPollDuration();
        this.charset = ((BaseJmsSourceConnectorConfig) ((Object) this.config)).characterSet();
        this.retryCondition = RetryCondition.retryOnConnectRetriable();
        this.retryPolicy =
                !((BaseJmsConnectorConfig) ((Object) this.config)).hasRetriesEnabled()
                        ? RetryPolicy.builder().withNoRetries().build()
                        : RetryPolicy.builder()
                        .maxAttempts(Integer.MAX_VALUE)
                        .maxRetryTimeout(
                                ((BaseJmsConnectorConfig) ((Object) this.config))
                                        .maxTotalTimeToRetry())
                        .backoffPolicy(
                                BackoffPolicies.exponentialJitter(
                                        (Duration)
                                                ((BaseJmsConnectorConfig)
                                                        ((Object) this.config))
                                                        .minTimeToWaitBetweenRetries(),
                                        (Duration)
                                                ((BaseJmsConnectorConfig)
                                                        ((Object) this.config))
                                                        .maxTimeToWaitBetweenRetries()))
                        .when(this.retryCondition)
                        .build();
    }

    @Override
    protected RecordConverter converter() {
        return new RecordConverter((BaseJmsSourceConnectorConfig) ((Object) this.config));
    }

    protected boolean closeConnectionBeforeRetry(Throwable t) {
        return false;
    }

    protected void closeBatchAndMarkPendingToCommit() {
        this.nextRecordStartsNewBatch.set(true);
        this.waitForAllPendingToCommit.set(true);
    }

    @Override
    protected boolean isRetriable(Throwable t) {
        return false;
    }

    protected JmsClientHelper<C> newJmsClientHelper(
            ConnectionFactory connectionFactory, String connectorNameAndTaskId) {
        return new JmsClientHelper<C>(this.config, connectionFactory, connectorNameAndTaskId);
    }

    protected JmsSourceRecord receive(long timeout) {
        LOG.trace("{} calling receive()", (Object) this);
        try {
            Message message;
            if (this.clientHelper.isClosed()) {
                LOG.debug("Connection is closed. Connecting...");
                this.clientHelper.connect();
                this.cleanupAfterConnectionReset.set(true);
            }
            if ((message = this.clientHelper.receive(timeout)) == null) {
                LOG.trace("{} No message received.", (Object) this);
                return null;
            }
            LOG.trace(
                    "{} Received message with id='{}'",
                    (Object) this,
                    (Object) message.getJMSMessageID());
            return this.converter.record(message);
        } catch (JMSException e) {
            if (this.closeConnectionBeforeRetry(e)) {
                this.clientHelper.close();
            }
            if (this.isRetriable(e)) {
                throw new RetriableException((Throwable) e);
            }
            throw new ConnectException((Throwable) e);
        }
    }

    @SuppressWarnings("PMD.AvoidBranchingStatementAsLastInLoop")
    public List<SourceRecord> poll() throws InterruptedException {
        if (this.commitException.get() != null) {
            Throwable e = this.commitException.get();
            this.commitException.set(null);
            throw new ConnectException(
                    "Encountered an unrecoverable exception while committing a record.", e);
        }
        LOG.trace("{} poll()", (Object) this);
        if (this.waitForAllPendingToCommit.get()) {
            this.pendingCommitsLock.lock();
            try {
                long pendingCount = this.numProduced.get();
                if (pendingCount > 0L) {
                    long start = this.clock.milliseconds();
                    int pendingCountStart = this.pendingMessages.size();
                    LOG.debug(
                            "{} Reached {} pending records set by '{}', so waiting up to 1000ms for"
                                    + " them to be committed to Kafka and acknowledged to JMS before"
                                    + " consuming more",
                            new Object[]{this, this.maxPending, "max.pending.messages"});
                    this.pendingCommits.await(1L, TimeUnit.SECONDS);
                    long millis = this.clock.milliseconds() - start;
                    int pendingCountRemain = this.pendingMessages.size();
                    if (pendingCountRemain > 0) {
                        int pendingCountCommitted = pendingCountStart - pendingCountRemain;
                        LOG.debug(
                                "{} Exceeded {}ms wait time for {} pending messages to be"
                                        + " committed: {} committed and {} remain",
                                new Object[]{
                                        this,
                                        millis,
                                        pendingCountStart,
                                        pendingCountCommitted,
                                        pendingCountRemain
                                });
                        List<SourceRecord> list = null;
                        return list;
                    }
                    LOG.debug(
                            "{} All {} pending messages have been committed in {}ms. Consuming"
                                    + " messages",
                            new Object[]{this, pendingCountStart, millis});
                }
            } finally {
                this.pendingCommitsLock.unlock();
            }
        }
        ArrayList<SourceRecord> records = null;
        this.duration =
                ((BaseJmsConnectorConfig) ((Object) this.config))
                        .jmsReceiveBlockDuration()
                        .toMillis();
        long exceedTimeMs = System.currentTimeMillis() + this.maxPollDuration;
        if (this.nextRecordStartsNewBatch.get()) {
            this.numProduced.set(0L);
        }
        for (int i = 0; i < this.batchSize; ++i) {
            this.nextRecordStartsNewBatch.set(false);
            if (i != 0 && this.exceededPollDuration(exceedTimeMs)) {
                LOG.debug(
                        "{} Returning {} records after exceeded max poll duration of {}ms",
                        new Object[]{this, this.recordCount(records), this.maxPollDuration});
                this.closeBatchAndMarkPendingToCommit();
                return records;
            }
            JmsSourceRecord record =
                    (JmsSourceRecord)
                            ((Object)
                                    this.retryPolicy.call(
                                            "receive JMS message",
                                            () -> this.receive(this.duration)));
            if (this.cleanupAfterConnectionReset.get()) {
                records = null;
                this.numProduced.set(0L);
                LOG.debug(
                        "Clearing {} pending message(s) because connection was reset.",
                        (Object) this.pendingMessages.size());
                this.pendingMessages.clear();
                this.cleanupAfterConnectionReset.set(false);
            }
            if (record == null) {
                LOG.debug(
                        "{} Returning {} records after receiving no new messages within {}ms",
                        new Object[]{this, this.recordCount(records), this.duration});
                this.closeBatchAndMarkPendingToCommit();
                return records;
            }
            if (records == null) {
                records = new ArrayList<SourceRecord>();
            }
            if (this.isLargeRecord(record)
                    && ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                    .getBehaviorOnError()
                    .equals("IGNORE")) {
                LOG.info(
                        "Large message will be acknowledged and removed from queue (behavior: {})",
                        (Object)
                                ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                        .getBehaviorOnError());
                this.acknowledgeLargeMessage(record);
            } else {
                records.add(record);
                this.numProduced.getAndIncrement();
                this.pendingMessages.put(record.internalMessageId, record);
            }
            this.duration = 10L;
            if (this.numProduced.get() < (long) this.maxPending) continue;
            LOG.debug(
                    "{} Returning {} records after reaching max pending records {}",
                    new Object[]{this, this.recordCount(records), this.maxPending});
            this.closeBatchAndMarkPendingToCommit();
            return records;
        }
        LOG.debug(
                "{} Returning {} records (full batch), with total of {} pending",
                new Object[]{this, this.recordCount(records), this.pendingMessages.size()});
        return records;
    }

    private long getMessageSizeInBytes(Message message) throws JMSException {
        try {
            if (message instanceof BytesMessage) {
                return ((BytesMessage) message).getBodyLength();
            }
            if (message instanceof TextMessage) {
                TextMessage textMessage = (TextMessage) message;
                String text = textMessage.getText();
                return text != null ? (long) text.getBytes(this.charset).length : 0L;
            }
            return 0L;
        } catch (Exception e) {
            LOG.debug(
                    "Could not determine size for message {}, treating as not large",
                    message.getClass().getName(),
                    e);
            return 0L;
        }
    }

    private boolean isLargeRecord(JmsSourceRecord record) {
        try {
            long messageSize = this.getMessageSizeInBytes(record.message);
            long recordSize = messageSize + 10240L;
            return recordSize > 0x800000L;
        } catch (JMSException e) {
            try {
                LOG.warn(
                        "Error checking message size for message {}, treating as not large",
                        (Object) record.message.getJMSMessageID(),
                        (Object) e);
            } catch (JMSException idException) {
                e.addSuppressed(idException);
                LOG.warn(
                        "Error checking message size and getting message ID, treating as not large",
                        e);
            }
            return false;
        }
    }

    private int recordCount(List<SourceRecord> records) {
        return records == null ? 0 : records.size();
    }

    private boolean exceededPollDuration(long exceedTimeMs) {
        return this.clock.milliseconds() > exceedTimeMs;
    }

    @Deprecated
    public void commitRecord(SourceRecord record) {
        this.commitRecord(record, null);
    }

    public void commitRecord(SourceRecord record, RecordMetadata metadata) {
        LOG.trace(
                "{} start commitRecord() with record id - {}",
                (Object) this,
                (Object) ((JmsSourceRecord) record).internalMessageId);
        this.pendingMessages.remove(((JmsSourceRecord) record).internalMessageId);
        if (this.waitForAllPendingToCommit.get() && this.pendingMessages.isEmpty()) {
            this.retryPolicy.call("Acknowledge Jms Message", () -> this.acknowledge(record));
            LOG.trace(
                    "{} complete acknowledge with record id - {}",
                    (Object) this,
                    (Object) ((JmsSourceRecord) record).internalMessageId);
            this.pendingCommitsLock.lock();
            try {
                this.waitForAllPendingToCommit.set(false);
                this.pendingCommits.signalAll();
            } finally {
                this.pendingCommitsLock.unlock();
            }
        }
    }

    private void acknowledgeLargeMessage(JmsSourceRecord record) {
        try {
            this.retryPolicy.call("Acknowledge Large JMS Message", () -> this.acknowledge(record));
            LOG.debug(
                    "Successfully acknowledged large message: {}",
                    (Object) record.internalMessageId);
        } catch (Exception e) {
            LOG.warn(
                    "Failed to acknowledge large message, messageId={}",
                    record.internalMessageId,
                    e);
        }
    }

    public Message acknowledge(SourceRecord record) {
        Message jmsMessage = ((JmsSourceRecord) record).message;
        try {
            if (this.clientHelper.isDeactivated()) {
                LOG.debug("Connection is deactivated. Skipping acknowledgement of message(s).");
                return jmsMessage;
            }
            if (this.clientHelper.isClosed()) {
                LOG.debug("Connection is closed. Skipping acknowledgement of message(s).");
                return jmsMessage;
            }
            this.clientHelper.acknowledge(jmsMessage);
            return jmsMessage;
        } catch (RetriableException e) {
            throw e;
        } catch (Throwable e) {
            if (this.closeConnectionBeforeRetry(e)) {
                LOG.warn("Closing connection on retriable exception", e);
                this.clientHelper.close();
            }
            if (this.isRetriable(e)) {
                LOG.warn("Returning message without acknowledging because connection is closed", e);
                return ((JmsSourceRecord) record).message;
            }
            this.commitException.set(e);
            throw new ConnectException(e);
        }
    }

    public void stop() {
        LOG.trace("{} stop()", (Object) this);
        if (this.clientHelper != null) {
            this.clientHelper.deactivate();
            LOG.info("Closing JMS connection");
            this.clientHelper.close();
        } else {
            LOG.info("{} JMS connection is null, skipping closing", (Object) this);
        }
    }

    public String connectorName() {
        return this.connectorName;
    }

    public int taskId() {
        return Integer.parseInt(this.taskId);
    }

    public String clientId() {
        return this.clientHelper.clientId();
    }

    public String toString() {
        return this.connectorNameAndTaskId;
    }
}

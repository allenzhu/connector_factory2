package io.automq.connect.jms.core.source;

import io.automq.connect.utils.retry.BackoffPolicies;
import io.automq.connect.utils.retry.BackoffPolicy;
import io.automq.connect.utils.retry.RetryBackoffInterrupted;
import io.automq.connect.utils.retry.RetryCondition;
import io.automq.connect.utils.retry.RetryPolicy;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Predicate;

import javax.jms.JMSException;
import javax.jms.Message;

public class MessageProcessor
        implements AutoCloseable,
        MessageChannel.Adapter<SessionId, Message, Long, JmsSourceRecord> {
    private static final Logger log = LoggerFactory.getLogger(MessageProcessor.class);
    private final Function<ConnectionId, JmsConnection> jmsConnectionSupplier;
    private final ConcurrentMap<ConnectionId, JmsConnection> connections =
            new ConcurrentHashMap<>();
    private final AtomicBoolean closing = new AtomicBoolean(false);
    private final AtomicBoolean connectionCreated = new AtomicBoolean(false);
    private final MessageChannel<SessionId, Message, JmsSourceRecord> channel;
    private final RecordFactory recordFactory;
    private final AtomicReference<Throwable> failError = new AtomicReference<>();
    private final Predicate<Throwable> isRecoverable;
    private final Lock createConnectionLock = new ReentrantLock();
    private final RetryPolicy retryPolicy;
    private final ConnectionId.Generator connectionIdGenerator = ConnectionId.createGenerator();
    private final UnacknowledgedMessageTracker unacknowledgedMessageTracker =
            UnacknowledgedMessageTracker.getInstance();

    public MessageProcessor(
            Function<ConnectionId, JmsConnection> jmsConnectionSupplier,
            RecordFactory recordFactory,
            Predicate<Throwable> isRecoverable,
            Duration maxTotalRetryTime,
            Duration minRetryWaitTime,
            Duration maxRetryWaitTime,
            int maxRecordBatchSize,
            int maxUnacknowledgedMessages) {
        this.jmsConnectionSupplier = Objects.requireNonNull(jmsConnectionSupplier);
        this.recordFactory = Objects.requireNonNull(recordFactory);
        this.isRecoverable = Objects.requireNonNull(isRecoverable);
        Objects.requireNonNull(maxTotalRetryTime);
        Objects.requireNonNull(maxRetryWaitTime);
        this.channel =
                new MessageChannel<>(
                        maxRecordBatchSize,
                        maxUnacknowledgedMessages,
                        this,
                        this::markMessageCommitted);
        RetryCondition retryCondition =
                RetryCondition.retryOnConnectRetriable().or(isRecoverable::test);
        if (maxTotalRetryTime.toMillis() <= 0L) {
            this.retryPolicy = RetryPolicy.builder().withNoRetries().build();
        } else {
            BackoffPolicy backoffPolicy =
                    BackoffPolicies.exponentialJitter(
                            (Duration) minRetryWaitTime, (Duration) maxRetryWaitTime);
            this.retryPolicy =
                    RetryPolicy.builder()
                            .maxAttempts(Integer.MAX_VALUE)
                            .maxRetryTimeout(maxTotalRetryTime)
                            .backoffPolicy(backoffPolicy)
                            .when(retryCondition)
                            .build();
        }
    }

    public boolean isClosed() {
        return !this.channel.isRunning();
    }

    public List<SourceRecord> poll(Duration initialReceiveTimeout, Duration nextReceiveTimeout) {
        if (this.closing.get()) {
            return null;
        }
        if (this.connectionCreated.compareAndSet(false, true)) {
            log.trace("Creating an initial JMS connection(with retries)");
            ConnectionId newConnectionId = this.startConnectionWithRetries();
            if (newConnectionId == null) {
                log.warn("The initial JMS connection wasn't created");
                this.connectionCreated.set(false);
                throw new ConnectException("Failed to create the initial JMS connection");
            }
        }
        this.connections.forEach((key, value) -> value.spawnNewConsumerSessions());
        Throwable error = this.failError.get();
        if (error != null) {
            throw new ConnectException(
                    String.format("Failed due to unrecoverable error: %s", error.getMessage()),
                    error);
        }
        return Collections.unmodifiableList(
                this.channel.poll(initialReceiveTimeout, nextReceiveTimeout));
    }

    protected ConnectionId startConnectionWithRetries() {
        if (!this.channel.isRunning()) {
            return null;
        }
        ConnectionId id = this.connectionIdGenerator.next();
        try {
            this.retryPolicy.call(
                    String.format("Connecting with %s", id),
                    () -> {
                        log.info("Trying to (re)establish connection with {}", (Object) id);
                        try {
                            this.tryStartConnection(id);
                            log.info(
                                    "Successfully (re)established connection with {}", (Object) id);
                        } catch (Throwable t) {
                            log.warn("Unable to (re)establish connection with {}", id, t);
                            throw t;
                        }
                        return id;
                    });
        } catch (RetryBackoffInterrupted e) {
            log.warn(
                    "RetryBackoffInterrupted (re)establishing connection with {}",
                    (Object) id,
                    (Object) e);
            return null;
        } catch (ConnectException e) {
            log.error("Exception (re)establishing connection with {}", (Object) id, (Object) e);
            this.failError.compareAndSet(null, e);
            return null;
        }
        return id;
    }

    private void tryStartConnection(ConnectionId id) throws ConnectException {
        try {
            this.createConnectionLock.lock();
            if (this.channel.isRunning()) {
                JmsConnection connection = this.jmsConnectionSupplier.apply(id);
                connection.start();
                this.connections.put(id, connection);
            }
        } finally {
            this.createConnectionLock.unlock();
        }
    }

    public int commitRecord(SourceRecord record, RecordMetadata metadata) {
        if (!this.channel.isRunning()) {
            return 0;
        }
        return this.channel.commitMessageInMessageChannel((JmsSourceRecord) record, metadata);
    }

    protected int markMessageCommitted(SessionId sessionId, Message message, Long generationId) {
        this.unacknowledgedMessageTracker.acknowledge(this.messageIdFrom(message));
        JmsConnection connection = this.connections.get(sessionId.connectionId);
        if (connection == null) {
            if (log.isTraceEnabled()) {
                log.trace(
                        "Message {} from {} were written to Kafka but could not be acknowledged"
                                + " because session/connection used to receive them has already been"
                                + " closed due to another problem",
                        (Object) this.messageIdFrom(message),
                        (Object) sessionId);
            }
            return 0;
        }
        return connection.commitMessage(sessionId, message, generationId);
    }

    @Override
    public void close() {
        if (this.closing.compareAndSet(false, true)) {
            try {
                this.createConnectionLock.lock();
                try {
                    this.closeAllConnections();
                } finally {
                    if (this.channel != null) {
                        this.channel.close();
                    }
                }
            } finally {
                this.createConnectionLock.unlock();
            }
        }
    }

    protected void failSession(
            ConnectionId connectionId, SessionId id, Throwable e, String action) {
        log.debug(
                "Failed to {} message using {}. Closing connection, reconnecting, and retrying."
                        + " Cause: {}",
                new Object[]{action, id != null ? id : connectionId, e.getMessage(), e});
        if (this.closeConnection(connectionId)) {
            if (!this.isRecoverable.test(e)) {
                log.debug(
                        "Failed to {} message using {}. Cause is non-recoverable; will fail in next"
                                + " poll: {}",
                        new Object[]{action, id != null ? id : connectionId, e.getMessage(), e});
                this.failError.compareAndSet(null, e);
                return;
            }
            ConnectionId newConnectionId = this.startConnectionWithRetries();
            if (newConnectionId == null) {
                return;
            }
        } else {
            log.trace(
                    "Skipping acknowledgement of message received on {} that was previously closed",
                    (Object) id);
        }
    }

    protected boolean closeConnection(ConnectionId id) {
        if (id == null) {
            return false;
        }
        JmsConnection connection = this.connections.remove(id);
        if (connection == null) {
            return false;
        }
        connection.close();
        return true;
    }

    protected void closeAllConnections() {
        Iterator<JmsConnection> sessionIter = this.connections.values().iterator();
        while (sessionIter.hasNext()) {
            JmsConnection session = sessionIter.next();
            if (session != null) {
                session.close();
            }
            sessionIter.remove();
        }
    }

    protected String messageIdFrom(Message message) {
        try {
            return message.getJMSMessageID();
        } catch (JMSException e) {
            log.debug("Failed to get JMS Message ID", (Throwable) e);
            return null;
        }
    }

    @Override
    public JmsSourceRecord createRecord(
            SessionId session, Message message, Long generationId, boolean lastRecordInBatch) {
        return this.recordFactory.newRecord(session, message, generationId, lastRecordInBatch);
    }

    @Override
    public SessionId sessionIdFrom(JmsSourceRecord record) {
        return record.sessionId;
    }

    @Override
    public Message messageFrom(JmsSourceRecord record) {
        return record.message;
    }

    @Override
    public Long generationIdFrom(JmsSourceRecord record) {
        return record.generationId;
    }

    public void receiveMessage(JmsSourceRecord record) {
        try {
            this.channel.add(record.sessionId, record, record.generationId);
            if (log.isTraceEnabled()) {
                log.trace(
                        "Added message {} from {} to the channel",
                        (Object) record.messageId,
                        (Object) record.sessionId);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.trace("Interrupted while waiting for message to be added", (Throwable) e);
        }
    }
}

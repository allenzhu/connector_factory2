package io.automq.connect.jms.core.source;

import io.automq.connect.utils.Strings;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;

import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;

public class JmsConnection implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(JmsConnection.class);
    private static final boolean TRANSACTION_MODE = false;
    private static final int ACKNOWLEDGE_MODE = 2;
    public static final int MAX_ITERATION_COUNT = 5;
    private final BaseJmsAsyncSourceConnectorConfig config;
    private final String connectorAndTaskName;
    private final ConnectionId id;
    private final ConnectionFactory connectionFactory;
    private final MessageReceiver receiver;
    private final Time clock;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger consumerSessionIncrementalId = new AtomicInteger(0);
    private final ExceptionHandler exceptionHandler;
    private final CountDownLatchProvider countDownLatchProvider;
    private final Executor consumerService;
    private final ConcurrentMap<SessionId, ConsumerSession> consumerSessions =
            new ConcurrentHashMap<SessionId, ConsumerSession>();
    private Connection connection;
    private String clientId;
    private final RecordFactory recordFactory;
    private final OffsetStorageReader offsetStorageReader;
    private final SessionFactory sessionFactory;

    public JmsConnection(
            BaseJmsAsyncSourceConnectorConfig config,
            ConnectionId connectionId,
            String connectorAndTaskName,
            ConnectionFactory connectionFactory,
            MessageReceiver receiver,
            Executor consumerService,
            ExceptionHandler exceptionHandler,
            CountDownLatchProvider countDownLatchProvider,
            RecordFactory recordFactory,
            OffsetStorageReader offsetStorageReader) {
        this(
                config,
                connectionId,
                connectorAndTaskName,
                connectionFactory,
                receiver,
                consumerService,
                exceptionHandler,
                countDownLatchProvider,
                recordFactory,
                offsetStorageReader,
                Time.SYSTEM);
    }

    JmsConnection(
            BaseJmsAsyncSourceConnectorConfig config,
            ConnectionId connectionId,
            String connectorAndTaskName,
            ConnectionFactory connectionFactory,
            MessageReceiver receiver,
            Executor consumerService,
            ExceptionHandler exceptionHandler,
            CountDownLatchProvider countDownLatchProvider,
            RecordFactory recordFactory,
            OffsetStorageReader offsetStorageReader,
            Time clock) {
        this.config = Objects.requireNonNull(config);
        this.connectorAndTaskName = Objects.requireNonNull(connectorAndTaskName);
        this.id = Objects.requireNonNull(connectionId);
        this.connectionFactory = Objects.requireNonNull(connectionFactory);
        this.receiver = Objects.requireNonNull(receiver);
        this.exceptionHandler = Objects.requireNonNull(exceptionHandler);
        this.consumerService = Objects.requireNonNull(consumerService);
        this.clock = Objects.requireNonNull(clock);
        this.countDownLatchProvider = Objects.requireNonNull(countDownLatchProvider);
        this.recordFactory = recordFactory;
        this.offsetStorageReader = offsetStorageReader;
        this.sessionFactory = new SessionFactory(config);
    }

    public BiFunction<JmsSession, String, StatusTopicClient> getStatusTopicClientSupplier() {
        return this::createStatusTopicClient;
    }

    private StatusTopicClient createStatusTopicClient(JmsSession session, String statusTopicName) {
        try {
            return new StatusTopicClient(
                    this.config,
                    session,
                    this.sessionFactory.createSession(this.connection),
                    statusTopicName);
        } catch (JMSException e) {
            throw new ConnectException("Failed to create status topic client", (Throwable) e);
        }
    }

    public boolean isRunning() {
        return this.running.get();
    }

    public int consumerSessionCount() {
        return this.consumerSessions.size();
    }

    public long consumerSessionsOpenCount() {
        return this.consumerSessions.entrySet().stream()
                .filter(k -> !((ConsumerSession) k.getValue()).isClosed())
                .count();
    }

    public void start() {
        if (this.running.compareAndSet(false, true)) {
            int consumerCount = this.config.consumerThreadCount();
            log.debug(
                    "Starting new JMS {} with {} consumer threads",
                    (Object) this.id,
                    (Object) consumerCount);
            try {
                if (Strings.isNullOrBlank((String) this.config.username())) {
                    log.debug("Connecting with no username/password");
                    this.connection = this.connectionFactory.createConnection();
                } else {
                    log.debug("Connecting with provided username/password");
                    this.connection =
                            this.connectionFactory.createConnection(
                                    this.config.username(), this.config.password());
                }
                this.maybeSetClientId();
                log.trace("Starting connection for JMS session {}", (Object) this.id);
                this.connection.start();
                this.spawnNewConsumerSessions();
                log.debug(
                        "Started JMS session {} with {} consumer threads",
                        (Object) this.id,
                        (Object) this.consumerSessions.size());
            } catch (JMSException e) {
                this.close();
                throw new ConnectException(
                        String.format(
                                "Failed to start new JMS session %s: %s", this.id, e.getMessage()),
                        (Throwable) e);
            }
        }
    }

    public synchronized void spawnNewConsumerSessions() {
        this.consumerSessions
                .entrySet()
                .removeIf(entry -> ((ConsumerSession) entry.getValue()).isClosed());
        for (int i = this.consumerSessions.size();
             i < this.config.consumerThreadCount();
             ++i) {
            this.createConsumerSession();
        }
    }

    protected ConsumerSession createConsumerSession() {
        try {
            Destination destination;
            int consumerNum = this.consumerSessionIncrementalId.incrementAndGet();
            log.info(
                    "Creating JMS consumer {} for session {}",
                    (Object) consumerNum,
                    (Object) this.id);
            JmsSession session = this.sessionFactory.createSession(this.connection);
            switch (this.config.getDestinationType()) {
                case QUEUE:
                {
                    destination = session.createQueue(this.config.destinationName);
                    break;
                }
                case TOPIC:
                {
                    destination = session.createTopic(this.config.destinationName);
                    break;
                }
                default:
                {
                    throw new UnsupportedOperationException(
                            "Destination type of '"
                                    + (Object) ((Object) this.config.getDestinationType())
                                    + "' is not supported.");
                }
            }
            MessageConsumer consumer = session.createConsumer(this.config, destination);
            log.info("Created consumer.");
            SessionId consumerId = new SessionId(this.id, consumerNum);
            int maxReceiveLimitPerConsumerSession =
                    this.config.maxPending() / this.config.consumerThreadCount();
            ConsumerSession consumerSession =
                    new ConsumerSession(
                            session,
                            consumerId,
                            consumer,
                            maxReceiveLimitPerConsumerSession,
                            this.config.jmsReceiveBlockDuration().toMillis(),
                            this.config.maxPollDuration(),
                            this.getStatusTopicClientSupplier());
            this.consumerSessions.put(consumerId, consumerSession);
            this.consumerService.execute(consumerSession);
            return consumerSession;
        } catch (JMSException e) {
            throw new ConnectException("Unable to create consumerSession", (Throwable) e);
        }
    }

    protected void receiveMessage(
            SessionId consumerId, Message message, long generationId, boolean lastMessageInBatch) {
        if (message != null) {
            this.receiver.accept(
                    this.recordFactory.newRecord(
                            consumerId, message, generationId, lastMessageInBatch));
        }
    }

    public int commitMessage(SessionId sessionId, Message message, Long generationId) {
        if (message == null) {
            return 0;
        }
        String messageId = this.messageIdFrom(message);
        if (sessionId == null) {
            if (log.isTraceEnabled()) {
                log.trace(
                        "Skipping acknowledgement of message {} due to no session ID",
                        (Object) messageId);
            }
            return 0;
        }
        ConsumerSession consumerSession = (ConsumerSession) this.consumerSessions.get(sessionId);
        if (!this.id.equals(sessionId.getConnectionId())
                || consumerSession == null
                || consumerSession.isClosed()) {
            if (log.isTraceEnabled()) {
                log.trace(
                        "Skipping acknowledgement of message {} since session {} has been closed",
                        (Object) messageId,
                        (Object) sessionId);
            }
            return 0;
        }
        int committedCount = 0;
        if (this.isRunning()) {
            committedCount = consumerSession.incrementAndReturnCommitted(generationId);
            if (log.isTraceEnabled()) {
                log.trace(
                        "Acknowledging that message {} and {} prior message(s) received with"
                                + " sessionId={} were written to Kafka",
                        new Object[]{this.messageIdFrom(message), committedCount, sessionId});
            }
        } else if (log.isTraceEnabled()) {
            log.trace(
                    "Skipping acknowledgement of message {} since connection has been shut down",
                    (Object) messageId);
        }
        return committedCount;
    }

    @Override
    public void close() {
        if (this.running.compareAndSet(true, false)) {
            log.info("closing jms connection");
            this.consumerSessions.forEach((k, v) -> v.close());
            this.consumerSessions.clear();
            if (this.connection != null) {
                try {
                    this.connection.close();
                } catch (JMSException e) {
                    log.debug("Unable to close JMS connection {}", (Object) this.id, (Object) e);
                } finally {
                    this.connection = null;
                }
            }
        }
    }

    protected void maybeSetClientId() {
        try {
            this.clientId = this.connection.getClientID();
        } catch (JMSException e) {
            log.info(
                    "Error getting client ID on connection {}, errorCode={}",
                    this.id,
                    e.getErrorCode(),
                    e);
        }
        if (Strings.isNotBlank((String) this.clientId)) {
            log.info(
                    "Found existing JMS client ID on connection {}: '{}'",
                    (Object) this.id,
                    (Object) this.clientId);
            return;
        }
        this.clientId = this.createClientId();
        try {
            log.info(
                    "Setting JMS client ID for connection {} to '{}'",
                    (Object) this.id,
                    (Object) this.clientId);
            this.connection.setClientID(this.clientId);
        } catch (JMSException e) {
            log.info(
                    "Unable to set client ID on connection {} to '{}'; the connection will continue"
                            + " without the desired ID, errorCode={}",
                    this.id,
                    this.clientId,
                    e.getErrorCode(),
                    e);
        }
    }

    protected String createClientId() {
        return this.config.isSubscriptionDurable()
                || Strings.isNotBlank((String) this.config.getStateTopicName())
                ? this.connectorAndTaskName
                : this.connectorAndTaskName + UUID.randomUUID().toString().substring(0, 8);
    }

    protected String messageIdFrom(Message message) {
        try {
            return message.getJMSMessageID();
        } catch (JMSException e) {
            return "<unknown>";
        }
    }

    protected class ConsumerSession implements AutoCloseable, Runnable {
        public static final long MAX_RECORD_COMMIT_TIMEOUT = 10L;
        private final JmsSession session;
        private final SessionId sessionId;
        private final MessageConsumer consumer;
        private final AtomicBoolean isClosed = new AtomicBoolean(false);
        private final AtomicInteger receivedCount = new AtomicInteger(0);
        private final AtomicInteger committedCount = new AtomicInteger(0);
        private final UnacknowledgedMessageTracker unacknowledgedMessageTracker;
        final AtomicLong generationNumber =
                new AtomicLong(
                        this.getSequenceFromKafkaOffset("generation-id", Collections.emptyMap())
                                .orElse(-1L));
        private final AtomicBoolean receiveComplete = new AtomicBoolean(false);
        private final int maxReceiveCount;
        private final long receiveTimeoutMillis;
        private final long maxPollDuration;
        private CountDownLatch countDownLatch;
        private Message firstMessage;
        private StatusTopicClient statusTopicClient;
        private final BiFunction<JmsSession, String, StatusTopicClient> statusTopicClientSupplier;

        public ConsumerSession(
                JmsSession session,
                SessionId sessionId,
                MessageConsumer consumer,
                int maxReceiveCount,
                long jmsReceiveBlockDuration,
                long maxPollDuration,
                BiFunction<JmsSession, String, StatusTopicClient> statusTopicClientSupplier) {
            this.session = Objects.requireNonNull(session);
            this.consumer = Objects.requireNonNull(consumer);
            this.sessionId = Objects.requireNonNull(sessionId);
            this.maxReceiveCount = maxReceiveCount;
            this.countDownLatch = JmsConnection.this.countDownLatchProvider.accept();
            this.receiveTimeoutMillis = jmsReceiveBlockDuration;
            this.maxPollDuration = maxPollDuration;
            this.statusTopicClientSupplier = statusTopicClientSupplier;
            this.unacknowledgedMessageTracker = UnacknowledgedMessageTracker.getInstance();
        }

        public MessageConsumer consumer() {
            return this.consumer;
        }

        public int incrementAndReturnCommitted(Long generationId) {
            if (generationId.longValue() != this.generationNumber.get()) {
                log.info(
                        "Ignoring committed record received from generation {}, current"
                                + " generation={}for session {}",
                        new Object[]{
                                generationId, this.generationNumber.get(), this.sessionId.id
                        });
                return 0;
            }
            int count = this.committedCount.incrementAndGet();
            if (count == this.maxReceiveCount
                    || this.receiveComplete.get() && count == this.receivedCount.get()) {
                log.debug(
                        "Ready to acknowledge {} messages on sessionId={}, generationId={}",
                        new Object[]{count, this.sessionId, generationId});
                this.countDownLatch.countDown();
            }
            return count;
        }

        void handleStateOnPotentialRestart() {
            if (!JmsConnection.this.config.isEosConfigured()) {
                return;
            }
            try {
                this.statusTopicClient =
                        this.statusTopicClientSupplier.apply(
                                this.session, JmsConnection.this.config.getStateTopicName());
                if (!this.unacknowledgedMessageTracker.awaitEmpty(
                        JmsConnection.this.config.maxKafkaRecordCommitTimeout(),
                        TimeUnit.MINUTES)) {
                    throw new ConnectException("Timed out waiting for committed messages");
                }
                Optional<Long> kafkaSequenceState =
                        this.getSequenceFromKafkaOffset("generation-id", Collections.emptyMap());
                Optional<SequenceState> mqSequenceState =
                        Optional.ofNullable(this.statusTopicClient.peek());
                if (mqSequenceState.isPresent()) {
                    log.info(
                            "MQ generation id = {}, kafka sequence state = {}",
                            (Object) mqSequenceState.get().getGenerationId(),
                            (Object) kafkaSequenceState.orElse(-1L));
                    if (this.mqSequenceMatchesKafkaSequence(
                            mqSequenceState.get(), kafkaSequenceState)) {
                        log.info(
                                "There are messages on MQ that have been delivered to the topic"
                                        + " already. Removing delivered messages from the source"
                                        + " queue.");
                        this.removeDeliveredMessagesFromSourceQueue();
                    } else if (!kafkaSequenceState.isPresent()
                            || !this.mqSequenceMatchesKafkaSequence(
                            mqSequenceState.get(), kafkaSequenceState)) {
                        log.info(
                                "There are messages on MQ that need to be redelivered to Kafka as"
                                        + " the previous attempt failed.");
                        this.clearSequenceStateBeforeRedelivery();
                    }
                } else {
                    log.info(
                            "No entry in mq sequence state. The connector is being newly created or"
                                    + " all the past messages have been committed to kafka");
                }
            } catch (JMSException e) {
                throw new ConnectException("Failed to handle connection start", (Throwable) e);
            }
        }

        private void removeDeliveredMessagesFromSourceQueue() throws JMSException {
            SequenceState sequenceState = this.statusTopicClient.consume(false);
            List<String> messageIdsToSkip =
                    sequenceState != null ? sequenceState.getMessageIds() : Collections.emptyList();
            this.drainAndAcknowledgeMQQueue(new HashSet<String>(messageIdsToSkip));
            this.statusTopicClient.acknowledge();
        }

        private void drainAndAcknowledgeMQQueue(Set<String> messageIds) throws JMSException {
            Message message = null;
            while (!messageIds.isEmpty()) {
                message = this.consumer.receive(this.receiveTimeoutMillis);
                if (message == null) {
                    throw new ConnectException(
                            "No message was received from MQ when trying to consume committed"
                                    + " unacknowledged messages");
                }
                String messageId = this.getJmsMessageId(message);
                if (!messageIds.contains(messageId)) {
                    log.error(
                            "Unknown message id {} was received from MQ when trying to consume"
                                    + " committed unacknowledged messages, expected {}",
                            (Object) messageId,
                            messageIds);
                    throw new ConnectException(
                            "Unknown message id was received from MQ when trying to consume"
                                    + " committed unacknowledged messages");
                }
                messageIds.remove(messageId);
            }
            if (message != null) {
                this.session.acknowledge(message);
            }
        }

        private void clearSequenceStateBeforeRedelivery() throws JMSException {
            this.statusTopicClient.consume(true);
            this.statusTopicClient.acknowledge();
            log.info("cleared data from status topic");
        }

        private boolean mqSequenceMatchesKafkaSequence(
                SequenceState mqSequenceState, Optional<Long> kafkaSequenceState) {
            return mqSequenceState.getGenerationId() == kafkaSequenceState.orElse(-1L).longValue();
        }

        public Optional<Long> getSequenceFromKafkaOffset(
                String offsetIdentifier, Map<String, String> sourceQueuePartition) {
            Map kafkaConnectOffset =
                    JmsConnection.this.offsetStorageReader.offset(sourceQueuePartition);
            return Optional.ofNullable(kafkaConnectOffset)
                    .map(offSetMap -> (Long) offSetMap.get(offsetIdentifier));
        }

        @Override
        public void run() {
            try {
                this.handleStateOnPotentialRestart();
                while (!this.isClosed() && JmsConnection.this.isRunning()) {
                    this.startNewGeneration();
                    this.tryConsumingRecords();
                    if (this.isClosed() || !JmsConnection.this.isRunning()) break;
                    if (this.firstMessage == null) {
                        try {
                            log.debug(
                                    "Received no messages from JMS Queue. Sleeping for a second and"
                                            + " retrying");
                            Thread.sleep(1000L);
                        } catch (Exception e) {
                            log.error(
                                    "Exception thrown while consumerSession was sleeping",
                                    (Throwable) e);
                        }
                        continue;
                    }
                    this.receiveComplete.set(true);
                    log.info(
                            "Receive completed with {} messages ",
                            (Object) this.receivedCount.get());
                    if (this.committedCount.get() == this.receivedCount.get()) {
                        this.acknowledge();
                        continue;
                    }
                    boolean ackWithinTimeout = false;
                    try {
                        ackWithinTimeout =
                                this.countDownLatch.await(
                                        JmsConnection.this.config.maxKafkaRecordCommitTimeout(),
                                        TimeUnit.MINUTES);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        log.error(
                                "Interrupted while waiting for all records to commit to Kafka;"
                                        + " closing session without acknowledgment",
                                e);
                    }
                    if (!this.isClosed() && ackWithinTimeout) {
                        this.acknowledge();
                        continue;
                    }
                    if (this.isClosed()) continue;
                    if (JmsConnection.this.config.isEosConfigured()) {
                        throw new ConnectException(
                                "Timeout waiting for all records to get committed to kafka");
                    }
                    this.close();
                }
            } catch (Throwable e) {
                log.error(
                        "Error while receiving message using {}: {}",
                        new Object[]{JmsConnection.this.id, e.getMessage(), e});
                this.handleException(e);
            }
            log.warn(
                    "Exiting consumerSession since either jmsConnection or consumerSession was"
                            + " closed.");
        }

        private void writeToStatusTopicClientIfApplicable(List<String> messageIds)
                throws JMSException {
            if (this.statusTopicClient != null && !messageIds.isEmpty()) {
                this.statusTopicClient.write(
                        new SequenceState(this.generationNumber.get(), messageIds));
            }
        }

        private void consumeFromStatusClientIfApplicable() throws JMSException {
            if (this.statusTopicClient != null) {
                this.statusTopicClient.consume(false);
            }
        }

        private void acknowledgeStatusTopicIfApplicable() {
            if (this.statusTopicClient != null) {
                this.statusTopicClient.acknowledge();
            }
        }

        private void handleException(Throwable e) {
            if (JmsConnection.this.running.get() && !this.isClosed.get()) {
                try {
                    JmsConnection.this.exceptionHandler.accept(
                            JmsConnection.this.id, this.sessionId, e);
                } catch (Throwable t) {
                    log.warn("Unexpected exception", t);
                }
            }
        }

        private boolean shouldContinueConsuming(int timeoutIteration, long startTime) {
            int currentReceivedCount = this.receivedCount.get();
            long elapsedTime = JmsConnection.this.clock.milliseconds() - startTime;
            if (currentReceivedCount >= this.maxReceiveCount) {
                log.debug(
                        "Exiting consumption loop for session {} - max records received: {}/{}",
                        new Object[]{this.sessionId, currentReceivedCount, this.maxReceiveCount});
                return false;
            }
            if (timeoutIteration >= 5) {
                log.debug(
                        "Exiting consumption loop for session {} - max timeout iterations reached:"
                                + " {}/{}",
                        new Object[]{this.sessionId, timeoutIteration, 5});
                return false;
            }
            if (this.maxPollDuration > 0L && elapsedTime >= this.maxPollDuration) {
                log.debug(
                        "Exiting consumption loop for session {} - max consume duration reached:"
                                + " {}ms/{}ms",
                        new Object[]{this.sessionId, elapsedTime, this.maxPollDuration});
                return false;
            }
            return true;
        }

        private void tryConsumingRecords() throws JMSException {
            int timeoutIteration = 0;
            long generationId = this.generationNumber.get();
            long startTime = JmsConnection.this.clock.milliseconds();
            Message lastMessage = null;
            ArrayList<String> messageIds = new ArrayList<String>();
            while (JmsConnection.this.isRunning()
                    && !this.isClosed()
                    && this.shouldContinueConsuming(timeoutIteration, startTime)) {
                try {
                    log.trace(
                            "Receiving message from consumer for client {} session {}, blocking up"
                                    + " to {} ms",
                            new Object[]{
                                    JmsConnection.this.clientId, this.session, this.receiveTimeoutMillis
                            });
                    long time = JmsConnection.this.clock.milliseconds();
                    Message message = this.consumer.receive(this.receiveTimeoutMillis);
                    time = JmsConnection.this.clock.milliseconds() - time;
                    if (message != null) {
                        timeoutIteration = 0;
                        log.trace(
                                "Received message in {}ms from consumer for client {} session {}"
                                        + " messageID {}",
                                new Object[]{
                                        time,
                                        JmsConnection.this.clientId,
                                        this.session,
                                        JmsConnection.this.messageIdFrom(message)
                                });
                        int count = this.receivedCount.incrementAndGet();
                        if (count == 1) {
                            this.firstMessage = message;
                        }
                        if (JmsConnection.this.config.isEosConfigured()) {
                            JmsConnection.this.receiveMessage(
                                    this.sessionId, lastMessage, generationId, false);
                        } else {
                            JmsConnection.this.receiveMessage(
                                    this.sessionId, message, generationId, false);
                        }
                        messageIds.add(this.getJmsMessageId(message));
                        lastMessage = message;
                        continue;
                    }
                    ++timeoutIteration;
                    log.trace(
                            "Received no message after blocking for {}ms from connection {}",
                            (Object) this.receiveTimeoutMillis,
                            (Object) JmsConnection.this.id);
                } catch (Throwable e) {
                    log.error(
                            "Error while receiving message using {}: {}",
                            new Object[]{JmsConnection.this.id, e.getMessage(), e});
                    this.writeLastMessage(lastMessage, generationId, messageIds);
                    this.handleException(e);
                    return;
                }
            }
            this.writeLastMessage(lastMessage, generationId, messageIds);
        }

        private void writeLastMessage(
                Message lastMessage, long generationId, List<String> messageIds)
                throws JMSException {
            if (lastMessage != null && JmsConnection.this.config.isEosConfigured()) {
                this.unacknowledgedMessageTracker.addAll(messageIds);
                this.writeToStatusTopicClientIfApplicable(messageIds);
                JmsConnection.this.receiveMessage(this.sessionId, lastMessage, generationId, true);
            }
        }

        private String getJmsMessageId(Message message) {
            try {
                return message.getJMSMessageID();
            } catch (JMSException e) {
                throw new ConnectException("Failed to extract message id", (Throwable) e);
            }
        }

        public boolean isClosed() {
            return this.isClosed.get();
        }

        public void acknowledge() {
            try {
                assert (this.firstMessage != null);
                log.debug("Acknowledging messages");
                this.consumeFromStatusClientIfApplicable();
                this.acknowledgeStatusTopicIfApplicable();
                this.session.acknowledge(this.firstMessage);
                this.unacknowledgedMessageTracker.acknowledgeAll();
                log.debug(
                        "Acknowledged session with first message {} and {} total messages with {}"
                                + " sessionID.",
                        new Object[]{
                                this.firstMessage.getJMSMessageID(),
                                this.committedCount.get(),
                                this.sessionId
                        });
            } catch (JMSException e) {
                if (JmsConnection.this.config.isEosConfigured()) {
                    this.handleException(e);
                }
                if (this.isClosed()) {
                    return;
                }
                log.error(
                        "Session tried acknowledging message, but failed with exception",
                        (Throwable) e);
            }
        }

        private void startNewGeneration() {
            this.committedCount.set(0);
            this.receivedCount.set(0);
            this.firstMessage = null;
            this.receiveComplete.set(false);
            this.countDownLatch = JmsConnection.this.countDownLatchProvider.accept();
            long newGenerationNumber = this.generationNumber.incrementAndGet();
            log.debug(
                    "Attempting to start generation={} for sessionID={}",
                    (Object) newGenerationNumber,
                    (Object) this.sessionId);
        }

        @Override
        public void close() {
            if (this.isClosed.compareAndSet(false, true)) {
                log.info(
                        "Closing consumer for client {} session {}",
                        JmsConnection.this.clientId,
                        this.session);
                try {
                    try {
                        this.consumer.close();
                        if (this.statusTopicClient != null) {
                            this.statusTopicClient.close();
                        }
                    } catch (JMSException e) {
                        log.debug(
                                "Ignoring error while closing session {} consumer for client {}",
                                this.sessionId,
                                JmsConnection.this.clientId,
                                e);
                    }
                } finally {
                    try {
                        this.session.close();
                    } catch (JMSException e) {
                        log.debug(
                                "Ignoring error while closing session {} for JMS connection {}",
                                this.sessionId,
                                JmsConnection.this.clientId,
                                e);
                    }
                }
            }
        }
    }

    @FunctionalInterface
    public static interface CountDownLatchProvider {
        public CountDownLatch accept();
    }

    @FunctionalInterface
    public static interface ExceptionHandler {
        public default void accept(ConnectionId connectionId, Throwable exception) {
            this.accept(connectionId, null, exception);
        }

        public void accept(ConnectionId var1, SessionId var2, Throwable var3);
    }

    @FunctionalInterface
    public static interface MessageReceiver {
        public void accept(JmsSourceRecord var1);
    }
}

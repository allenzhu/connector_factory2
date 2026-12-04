package io.automq.connect.jms.core.source;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import javax.jms.ConnectionFactory;

public abstract class BaseJmsAsyncSourceTask<C extends BaseJmsAsyncSourceConnectorConfig>
        extends AbstractJmsSourceTask<C> {
    private static final Logger log = LoggerFactory.getLogger(BaseJmsAsyncSourceTask.class);
    private static final Duration NEXT_POLL_WAIT_TIME = Duration.ofMillis(10L);
    private final AtomicInteger threadCounter = new AtomicInteger();
    protected C config;
    private String connectorNameAndTaskId;
    private ConnectionFactory connectionFactory;
    private MessageProcessor messageProcessor;
    private ExecutorService consumerService;

    @Override
    protected abstract C config(Map<String, String> var1);

    public void start(Map<String, String> settings) {
        String connectorName = settings.get("name");
        String taskId = settings.get("task.jms.id");
        this.connectorNameAndTaskId = String.format("%s-%s", connectorName, taskId);
        log.trace("{} start()", (Object) this);
        this.config = this.config(settings);
        this.connectionFactory = this.connectionFactory();
        this.consumerService = Executors.newCachedThreadPool(this::newConsumerReceiveThread);
        this.messageProcessor =
                new MessageProcessor(
                        this::createConnection,
                        new RecordFactory(
                                new RecordConverter(
                                        (BaseJmsSourceConnectorConfig) ((Object) this.config))),
                        this::isRetriable,
                        ((BaseJmsConnectorConfig) ((Object) this.config)).maxTotalTimeToRetry(),
                        ((BaseJmsConnectorConfig) ((Object) this.config))
                                .minTimeToWaitBetweenRetries(),
                        ((BaseJmsConnectorConfig) ((Object) this.config))
                                .maxTimeToWaitBetweenRetries(),
                        ((BaseJmsConnectorConfig) ((Object) this.config)).batchSize(),
                        ((BaseJmsConnectorConfig) ((Object) this.config)).maxPending());
        UnacknowledgedMessageTracker.getInstance().reset();
    }

    public List<SourceRecord> poll() {
        log.trace("{} poll()", (Object) this);
        List<SourceRecord> batch =
                this.messageProcessor.poll(
                        ((BaseJmsConnectorConfig) ((Object) this.config)).initialPollWaitTime(),
                        NEXT_POLL_WAIT_TIME);
        if (log.isDebugEnabled()) {
            log.debug("Return {} records", (Object) (batch == null ? 0 : batch.size()));
        }
        if (batch != null && !batch.isEmpty() && this.context.transactionContext() != null) {
            SourceRecord lastRecord = batch.get(batch.size() - 1);
            if (((JmsSourceRecord) lastRecord).lastRecordInTransaction) {
                log.debug(
                        "Committable record: {}",
                        (Object) ((JmsSourceRecord) lastRecord).messageId);
                this.context.transactionContext().commitTransaction(lastRecord);
            }
        }
        return batch;
    }

    public void commitRecord(SourceRecord record) {
        this.commitRecord(record, null);
    }

    public void commitRecord(SourceRecord record, RecordMetadata metadata) {
        String msgId = "";
        String sessionId = "";
        if (record instanceof JmsSourceRecord) {
            msgId = ((JmsSourceRecord) record).messageId;
            sessionId = ((JmsSourceRecord) record).sessionId.toString();
        }
        if (log.isTraceEnabled()) {
            log.trace(
                    "{} commitRecord(topic={}, partition={}, offset={}, timestamp={}, messageId={},"
                            + " sessionId={})",
                    new Object[]{
                            this,
                            record.topic(),
                            record.kafkaPartition(),
                            metadata != null && metadata.hasOffset()
                                    ? Long.valueOf(metadata.offset())
                                    : "",
                            metadata != null && metadata.hasTimestamp()
                                    ? Long.valueOf(metadata.timestamp())
                                    : "",
                            msgId,
                            sessionId
                    });
        }
        int acked = this.messageProcessor.commitRecord(record, metadata);
        if (log.isTraceEnabled()) {
            log.trace(
                    "Marked {} messages committed to Kafka for sessionId={}, last record with"
                            + " topic={}, partition={}, offset={}, timestamp={}, messageId={}",
                    new Object[]{
                            acked,
                            sessionId,
                            record.topic(),
                            record.kafkaPartition(),
                            metadata != null && metadata.hasOffset()
                                    ? Long.valueOf(metadata.offset())
                                    : "",
                            metadata != null && metadata.hasTimestamp()
                                    ? Long.valueOf(metadata.timestamp())
                                    : "",
                            msgId
                    });
        }
    }

    public void stop() {
        log.info("{} Stopping task and closing JMS connection(s)", (Object) this);
        this.messageProcessor.close();
        log.trace("{} shutting down consumer executor service", (Object) this);
        this.consumerService.shutdownNow();
        log.trace("{} stop() completed", (Object) this);
    }

    public String toString() {
        return this.connectorNameAndTaskId;
    }

    @Override
    public RecordConverter converter() {
        return new RecordConverter((BaseJmsSourceConnectorConfig) ((Object) this.config));
    }

    protected Thread newConsumerReceiveThread(Runnable runnable) {
        return new Thread(runnable, this.nextThreadName());
    }

    protected String nextThreadName() {
        return this.connectorNameAndTaskId + "-jms-consumer" + this.threadCounter.incrementAndGet();
    }

    protected JmsConnection createConnection(ConnectionId connectionId) {
        log.trace("{} createConnection({})", (Object) this, (Object) connectionId);
        try {
            JmsConnection jmsConnection =
                    new JmsConnection(
                            (BaseJmsAsyncSourceConnectorConfig) ((Object) this.config),
                            connectionId,
                            this.connectorNameAndTaskId,
                            this.connectionFactory,
                            this.messageProcessor::receiveMessage,
                            this.consumerService,
                            this::handleSessionException,
                            this::countDownLatchProvider,
                            new RecordFactory(
                                    new RecordConverter(
                                            (BaseJmsSourceConnectorConfig) ((Object) this.config))),
                            this.context.offsetStorageReader());
            return jmsConnection;
        } finally {
            log.trace("{} createConnection({}) completed", (Object) this, (Object) connectionId);
        }
    }

    protected void handleSessionException(
            ConnectionId connectionId, SessionId sessionId, Throwable e) {
        this.messageProcessor.failSession(connectionId, sessionId, e, "consume");
    }

    @Override
    protected boolean isRetriable(Throwable t) {
        return false;
    }

    public CountDownLatch countDownLatchProvider() {
        return new CountDownLatch(1);
    }
}

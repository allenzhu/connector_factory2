package io.automq.connect.rabbitmq;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.DefaultConsumer;
import com.rabbitmq.client.ShutdownListener;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Source task that consumes and acknowledges RabbitMQ deliveries. */
public class RabbitMQSourceTask extends SourceTask {
    private static final Logger LOG = LoggerFactory.getLogger(RabbitMQSourceTask.class);
    private static final String VERSION = "1.8.11";
    static final int DEFAULT_MAX_CREATE_ATTEMPTS = 5;
    static final long DEFAULT_INITIAL_BACKOFF_MS = 1000L;

    int maxCreateAttempts = DEFAULT_MAX_CREATE_ATTEMPTS;
    long initialBackoffMs = DEFAULT_INITIAL_BACKOFF_MS;
    RabbitMQSourceConnectorConfig config;
    RecordBuffer records;
    ConnectConsumer consumer;
    Channel channel;
    Connection connection;
    AtomicBoolean channelShutdown;

    @Override
    public String version() {
        return VERSION;
    }

    @Override
    public void start(Map<String, String> settings) {
        LOG.info("Starting rabbitmq source task");
        buildConfigAndRecords(settings);
        channelShutdown = new AtomicBoolean(false);
        consumer = new ConnectConsumer(records, config);
        startRabbitMQClient();
    }

    private void startRabbitMQClient() {
        ConnectionFactory connectionFactory = config.connectionFactory;
        try {
            LOG.info("Opening connection to RabbitMQ host");
            connection = connectionFactory.newConnection();
        } catch (IOException | TimeoutException exception) {
            throw new ConnectException(exception);
        }
        try {
            createChannel();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new ConnectException("Interrupted during task startup", exception);
        }
    }

    void createChannel() throws InterruptedException {
        long backoff = initialBackoffMs;
        IOException lastFailure = null;
        for (int attempt = 1; attempt <= maxCreateAttempts; attempt++) {
            try {
                attemptCreateChannel();
                LOG.info("RabbitMQ channel set up successfully (attempt {})", attempt);
                return;
            } catch (IOException exception) {
                lastFailure = exception;
                LOG.warn("createChannel attempt {}/{} failed", attempt, maxCreateAttempts, exception);
                if (attempt < maxCreateAttempts) {
                    LOG.info("Retrying channel setup in {} ms", backoff);
                    Thread.sleep(backoff);
                    backoff *= 2;
                }
            }
        }
        throw new ConnectException(
            "Failed to set up RabbitMQ channel after " + maxCreateAttempts
                + " attempts. Check broker connectivity and queue configuration.",
            lastFailure);
    }

    private void attemptCreateChannel() throws IOException {
        LOG.info("Creating RabbitMQ channel");
        consumer.clearSubscriptions();
        records.clear();
        Channel candidate = connection.createChannel();
        if (candidate == null) {
            throw new IOException("Unable to open main channel: channel-max has been reached");
        }
        boolean committed = false;
        try {
            List<String> survivors = preCheckQueues(connection, config.queues);
            int skipped = config.queues.size() - survivors.size();
            if (skipped > 0 && RabbitMQSourceConnectorConfig.FAIL_FAST.equals(config.queueFailureTolerance)) {
                throw new ConnectException("Fail-fast: " + skipped + " configured queue(s) cannot be subscribed to.");
            }
            if (survivors.isEmpty()) {
                throw new IOException("None of the configured queues exist on the broker");
            }
            candidate.basicQos(config.prefetchCount, config.prefetchGlobal);
            for (String queue : survivors) {
                String topic = config.topicFor(queue);
                consumer.rememberSubscription(queue, queue, topic);
                candidate.basicConsume(queue, false, queue, (Consumer) consumer);
                LOG.info("Subscribed queue '{}' (tag={}) -> Kafka topic '{}'", queue, queue, topic);
            }
            registerShutdownListener(candidate);
            channel = candidate;
            channelShutdown.set(false);
            committed = true;
        } finally {
            if (!committed) {
                closeQuietly(candidate);
            }
        }
    }

    private static void closeQuietly(Channel channel) {
        if (channel == null || !channel.isOpen()) {
            return;
        }
        try {
            channel.close();
        } catch (Exception exception) {
            LOG.debug("Failed to close RabbitMQ channel during cleanup", exception);
        }
    }

    private void registerShutdownListener(Channel candidate) {
        candidate.addShutdownListener((ShutdownListener) exception -> {
            if (exception.isHardError()) {
                LOG.debug("RabbitMQ channel closed after a connection exception", exception);
            } else {
                channelShutdown.set(true);
                LOG.error("RabbitMQ channel closed with a channel-level exception", exception);
            }
        });
    }

    private List<String> preCheckQueues(Connection brokerConnection, List<String> queues) throws IOException {
        List<String> survivors = new ArrayList<>(queues.size());
        Channel probe = null;
        try {
            for (String queue : queues) {
                if (probe == null || !probe.isOpen()) {
                    probe = brokerConnection.createChannel();
                    if (probe == null) {
                        throw new IOException("Unable to open probe channel: channel-max has been reached");
                    }
                    probe.basicQos(1);
                }
                try {
                    String tag = probe.basicConsume(queue, false, (Consumer) new DefaultConsumer(probe));
                    probe.basicCancel(tag);
                    survivors.add(queue);
                } catch (IOException exception) {
                    LOG.warn("Pre-check skipped queue '{}'", queue, exception);
                    closeQuietly(probe);
                    probe = null;
                }
            }
        } finally {
            closeQuietly(probe);
        }
        return survivors;
    }

    protected void buildConfigAndRecords(Map<String, String> settings) {
        config = new RabbitMQSourceConnectorConfig(settings);
        records = new RecordBuffer(config.batchSize, config.backoffTimeMs);
    }

    @Deprecated
    public void commitRecord(SourceRecord record) throws InterruptedException {
        commitRecord(record, null);
    }

    @Override
    public void commitRecord(SourceRecord record, RecordMetadata metadata) throws InterruptedException {
        Long deliveryTag = (Long) record.sourceOffset().get("deliveryTag");
        try {
            if (!channelShutdown.get()) {
                channel.basicAck(deliveryTag, false);
            } else {
                LOG.warn("RabbitMQ channel is shut down; skipping acknowledgement");
            }
        } catch (IOException exception) {
            if (channelShutdown.get()) {
                LOG.warn("RabbitMQ channel is shut down; skipping acknowledgement", exception);
            }
            LOG.debug("Failed to acknowledge RabbitMQ delivery; Connect will retry", exception);
            throw new RetriableException(exception);
        }
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        List<SourceRecord> batch = records.getBatch();
        recoverChannelIfNeeded();
        return batch;
    }

    void recoverChannelIfNeeded() throws InterruptedException {
        if (channelShutdown.get() && connection.isOpen()) {
            LOG.info("Channel-level exception detected; attempting recovery");
            records.clear();
            consumer.clearSubscriptions();
            createChannel();
        }
    }

    @Override
    public void stop() {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (IOException exception) {
            LOG.error("Exception thrown while closing RabbitMQ connection", exception);
        }
    }
}

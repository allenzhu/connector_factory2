package io.automq.connect.rabbitmq.sink;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import io.automq.connect.utils.retry.RetryCondition;
import io.automq.connect.utils.retry.RetryPolicy;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Values;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RabbitMQSinkTask extends SinkTask {
    private static final Logger LOG = LoggerFactory.getLogger(RabbitMQSinkTask.class);

    private RabbitMQSinkConnectorConfig config;
    private Connection connection;
    private Channel channel;

    @Override
    public void start(Map<String, String> settings) {
        config = new RabbitMQSinkConnectorConfig(settings);
        ConnectionFactory connectionFactory = config.connectionFactory();
        try {
            LOG.info("Opening connection to RabbitMQ host");
            connection = connectionFactory.newConnection();
            LOG.info("Creating RabbitMQ channel");
            channel = connection.createChannel();
            if (channel == null) {
                throw new IOException("No more channels available");
            }
            channel.confirmSelect();
        } catch (IOException | TimeoutException e) {
            closeResources();
            throw new ConnectException("Failed to initialize RabbitMQ publisher", e);
        }
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        List<SinkRecord> sinkRecords = new ArrayList<>(records);
        List<List<SinkRecord>> batches = new ArrayList<>();
        for (int i = 0; i < sinkRecords.size(); i += config.maxBatchSize()) {
            batches.add(sinkRecords.subList(i, Math.min(i + config.maxBatchSize(), sinkRecords.size())));
        }

        RetryPolicy retryPolicy = retryPolicy(config.retries());
        LOG.info("Starting publishing {} batch(es) to RabbitMQ", batches.size());
        for (int index = 0; index < batches.size(); index++) {
            int batchNumber = index + 1;
            List<SinkRecord> batch = batches.get(index);
            LOG.info("Attempting RabbitMQ batch {} of {}", batchNumber, batches.size());
            retryPolicy.call(
                    String.format("publish batch #%d and get acks from RabbitMQ", batchNumber),
                    () -> {
                        publishBatch(batch);
                        return null;
                    });
        }
    }

    static RetryPolicy retryPolicy(int maxRetries) {
        RetryPolicy.Builder builder = RetryPolicy.builder().maxRetries(maxRetries);
        if (maxRetries > 0) {
            builder.when(RetryCondition.retryOn(IOException.class, TimeoutException.class));
        }
        return builder.build();
    }

    private void publishBatch(List<SinkRecord> batch) throws IOException, InterruptedException, TimeoutException {
        Map<String, String> topicQueueMap = config.topicQueueMap();
        for (SinkRecord record : batch) {
            if (record.value() != null && !(record.value() instanceof byte[])) {
                throw new ConnectException("Record value must be byte[] or null");
            }
            String mappedQueue = topicQueueMap.get(record.topic());
            String exchange = mappedQueue == null ? config.exchange() : "";
            String routingKey = mappedQueue == null ? config.routingKey() : mappedQueue;
            try {
                channel.basicPublish(exchange, routingKey, messageProperties(record), (byte[]) record.value());
            } catch (IOException e) {
                LOG.error("Failed to publish record to RabbitMQ, topic={}", record.topic(), e);
                throw new DataException("Failed to publish record to RabbitMQ", e);
            }
        }
        channel.waitForConfirmsOrDie(config.timeout());
    }

    private AMQP.BasicProperties messageProperties(SinkRecord record) {
        AMQP.BasicProperties.Builder properties = new AMQP.BasicProperties.Builder()
                .deliveryMode(config.deliveryMode().getMode());
        if (config.forwardKafkaKey() && record.key() != null) {
            properties.correlationId(Values.convertToString(record.keySchema(), record.key()));
        }

        Map<String, Object> headers = new HashMap<>();
        if (config.forwardKafkaMetadata()) {
            headers.put(MessageProperty.KAFKA_TOPIC.name(), record.topic());
            headers.put(MessageProperty.KAFKA_PARTITION.name(), record.kafkaPartition());
            headers.put(MessageProperty.KAFKA_OFFSET.name(), record.kafkaOffset());
        }
        if (config.forwardKafkaHeaders()) {
            for (Header header : record.headers()) {
                if (header.value() != null) {
                    headers.put("kafka-" + header.key(), Values.convertToString(header.schema(), header.value()));
                }
            }
        }
        return properties.headers(headers).build();
    }

    @Override
    public Map<TopicPartition, OffsetAndMetadata> preCommit(
            Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        return super.preCommit(currentOffsets);
    }

    @Override
    public void stop() {
        closeResources();
    }

    private void closeResources() {
        if (channel != null) {
            try {
                channel.close();
            } catch (AlreadyClosedException e) {
                LOG.debug("RabbitMQ channel was already closed", e);
            } catch (IOException | TimeoutException e) {
                LOG.error("Failed to close RabbitMQ channel", e);
            }
        }
        if (connection != null) {
            try {
                connection.close();
            } catch (IOException e) {
                LOG.error("Failed to close RabbitMQ connection", e);
            }
        }
    }

    @Override
    public String version() {
        return "1.8.11";
    }
}

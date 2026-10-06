package io.automq.connect.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownSignalException;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** RabbitMQ callback that places deliveries into the Connect poll buffer. */
final class ConnectConsumer implements Consumer {
    private static final Logger LOG = LoggerFactory.getLogger(ConnectConsumer.class);
    private final RecordBuffer records;
    private final RabbitMQSourceConnectorConfig config;
    private final SourceRecordBuilder sourceRecordBuilder;
    private final Map<String, String> tagToTopic = new ConcurrentHashMap<>();
    private final Map<String, String> tagToQueue = new ConcurrentHashMap<>();

    ConnectConsumer(RecordBuffer records, RabbitMQSourceConnectorConfig config) {
        this.records = records;
        this.config = config;
        sourceRecordBuilder = new SourceRecordBuilder(config);
    }

    void rememberSubscription(String consumerTag, String queue, String topic) {
        tagToTopic.put(consumerTag, topic);
        tagToQueue.put(consumerTag, queue);
    }

    void clearSubscriptions() {
        tagToTopic.clear();
        tagToQueue.clear();
    }

    @Override
    public void handleConsumeOk(String consumerTag) {
        LOG.trace("handleConsumeOk({})", consumerTag);
    }

    @Override
    public void handleCancelOk(String consumerTag) {
        LOG.trace("handleCancelOk({})", consumerTag);
    }

    @Override
    public void handleCancel(String consumerTag) throws IOException {
        String queue = tagToQueue.getOrDefault(consumerTag, "<unknown>");
        LOG.warn("Queue '{}' was cancelled by broker; consumption will resume after channel recovery.", queue);
    }

    @Override
    public void handleShutdownSignal(String consumerTag, ShutdownSignalException exception) {
        LOG.trace("handleShutdownSignal({}, {})", consumerTag, exception.toString());
    }

    @Override
    public void handleRecoverOk(String consumerTag) {
        LOG.trace("handleRecoverOk({})", consumerTag);
    }

    @Override
    public void handleDelivery(
        String consumerTag,
        Envelope envelope,
        AMQP.BasicProperties properties,
        byte[] body) throws IOException {
        String topic = tagToTopic.getOrDefault(consumerTag, config.kafkaTopic);
        SourceRecord record = sourceRecordBuilder.sourceRecord(consumerTag, envelope, properties, body, topic);
        records.add(record);
    }
}

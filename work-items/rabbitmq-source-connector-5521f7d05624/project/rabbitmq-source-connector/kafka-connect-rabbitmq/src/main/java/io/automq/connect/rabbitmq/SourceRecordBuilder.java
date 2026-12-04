package io.automq.connect.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Envelope;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;

/** Builds source records while preserving RabbitMQ delivery metadata. */
final class SourceRecordBuilder {
    private final RabbitMQSourceConnectorConfig config;
    private final LongSupplier clock;

    SourceRecordBuilder(RabbitMQSourceConnectorConfig config) {
        this(config, System::currentTimeMillis);
    }

    SourceRecordBuilder(RabbitMQSourceConnectorConfig config, LongSupplier clock) {
        this.config = config;
        this.clock = clock;
    }

    SourceRecord sourceRecord(
        String consumerTag,
        Envelope envelope,
        AMQP.BasicProperties basicProperties,
        byte[] payload,
        String topic) {
        long timestamp = basicProperties.getTimestamp() == null
            ? clock.getAsLong()
            : basicProperties.getTimestamp().getTime();
        ConnectHeaders headers = new ConnectHeaders();
        MessageConverter.consumerTag(consumerTag, headers);
        MessageConverter.basicProperties(basicProperties, headers);
        MessageConverter.envelope(envelope, headers);
        MessageConverter.headers(basicProperties, headers);
        return new SourceRecord(
            Map.of("queues", String.join(",", config.queues)),
            Map.of("deliveryTag", envelope.getDeliveryTag()),
            topic,
            null,
            Schema.STRING_SCHEMA,
            basicProperties.getMessageId(),
            Schema.BYTES_SCHEMA,
            payload,
            timestamp,
            headers);
    }
}

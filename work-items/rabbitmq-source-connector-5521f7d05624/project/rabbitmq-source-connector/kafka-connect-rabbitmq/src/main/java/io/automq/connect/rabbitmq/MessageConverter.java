package io.automq.connect.rabbitmq;

import com.rabbitmq.client.BasicProperties;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.LongString;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.header.Headers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Converts AMQP properties and envelope fields to Kafka Connect headers. */
public final class MessageConverter {
    static final String HEADER_CONTENTTYPE = "rabbitmq.content.type";
    static final String HEADER_CONSUMER_TAG = "rabbitmq.consumer.tag";
    static final String HEADER_CONTENTENCODING = "rabbitmq.content.encoding";
    static final String HEADER_HEADERS_PREFIX = "rabbitmq.headers.";
    static final String HEADER_DELIVERYMODE = "rabbitmq.delivery.mode";
    static final String HEADER_PRIORITY = "rabbitmq.priority";
    static final String HEADER_CORRELATIONID = "rabbitmq.correlation.id";
    static final String HEADER_REPLYTO = "rabbitmq.reply.to";
    static final String HEADER_EXPIRATION = "rabbitmq.expiration";
    static final String HEADER_MESSAGEID = "rabbitmq.message.id";
    static final String HEADER_TIMESTAMP = "rabbitmq.timestamp";
    static final String HEADER_TYPE = "rabbitmq.type";
    static final String HEADER_USERID = "rabbitmq.user.id";
    static final String HEADER_APPID = "rabbitmq.app.id";
    static final String HEADER_DELIVERYTAG = "rabbitmq.delivery.tag";
    static final String HEADER_ISREDELIVER = "rabbitmq.redeliver";
    static final String HEADER_EXCHANGE = "rabbitmq.exchange";
    static final String HEADER_ROUTINGKEY = "rabbitmq.routing.key";
    private static final Logger LOG = LoggerFactory.getLogger(MessageConverter.class);
    static final Map<Class<?>, Schema> FIELD_LOOKUP;

    private MessageConverter() {
    }

    public static void envelope(Envelope envelope, Headers headers) {
        headers.addLong(HEADER_DELIVERYTAG, envelope.getDeliveryTag());
        headers.addBoolean(HEADER_ISREDELIVER, envelope.isRedeliver());
        headers.addString(HEADER_EXCHANGE, envelope.getExchange());
        headers.addString(HEADER_ROUTINGKEY, envelope.getRoutingKey());
    }

    public static void headers(BasicProperties properties, Headers headers) {
        Map<String, Object> input = properties.getHeaders();
        if (input == null) {
            return;
        }
        for (Map.Entry<String, Object> entry : input.entrySet()) {
            String headerKey = HEADER_HEADERS_PREFIX + entry.getKey();
            Object headerValue = entry.getValue();
            if (headerValue instanceof LongString) {
                headerValue = headerValue.toString();
            } else if (headerValue instanceof List<?>) {
                List<String> values = new ArrayList<>();
                for (Object value : (List<?>) headerValue) {
                    values.add(String.valueOf(value));
                }
                headerValue = values;
            } else if (headerValue instanceof Map<?, ?>) {
                headerValue = headerValue.toString();
            }
            if (headerValue == null) {
                headers.add(headerKey, null, Schema.OPTIONAL_STRING_SCHEMA);
            } else {
                Schema schema = FIELD_LOOKUP.get(headerValue.getClass());
                if (schema == null) {
                    throw new DataException(String.format(
                        "Could not determine the type for field '%s' type '%s'",
                        entry.getKey(), headerValue.getClass().getName()));
                }
                LOG.trace("Storing RabbitMQ header {}", headerKey);
                headers.add(headerKey, headerValue, schema);
            }
        }
    }

    public static void basicProperties(BasicProperties properties, Headers headers) {
        if (properties == null) {
            return;
        }
        headers.addString(HEADER_CONTENTTYPE, properties.getContentType());
        headers.addString(HEADER_CONTENTENCODING, properties.getContentEncoding());
        headers.addInt(HEADER_DELIVERYMODE, properties.getDeliveryMode() == null ? 1 : properties.getDeliveryMode());
        headers.addInt(HEADER_PRIORITY, properties.getPriority() == null ? 0 : properties.getPriority());
        headers.addString(HEADER_CORRELATIONID, properties.getCorrelationId());
        headers.addString(HEADER_REPLYTO, properties.getReplyTo());
        headers.addString(HEADER_EXPIRATION, properties.getExpiration());
        headers.addString(HEADER_MESSAGEID, properties.getMessageId());
        headers.addTimestamp(HEADER_TIMESTAMP, properties.getTimestamp());
        headers.addString(HEADER_TYPE, properties.getType());
        headers.addString(HEADER_USERID, properties.getUserId());
        headers.addString(HEADER_APPID, properties.getAppId());
    }

    public static void consumerTag(String consumerTag, Headers headers) {
        headers.addString(HEADER_CONSUMER_TAG, consumerTag);
    }

    static {
        Map<Class<?>, Schema> fields = new HashMap<>();
        fields.put(String.class, Schema.STRING_SCHEMA);
        fields.put(Byte.class, Schema.INT8_SCHEMA);
        fields.put(Short.class, Schema.INT16_SCHEMA);
        fields.put(Integer.class, Schema.INT32_SCHEMA);
        fields.put(Long.class, Schema.INT64_SCHEMA);
        fields.put(Float.class, Schema.FLOAT32_SCHEMA);
        fields.put(Double.class, Schema.FLOAT64_SCHEMA);
        fields.put(Boolean.class, Schema.BOOLEAN_SCHEMA);
        fields.put(ArrayList.class, SchemaBuilder.array(Schema.STRING_SCHEMA).build());
        fields.put(Date.class, Timestamp.SCHEMA);
        FIELD_LOOKUP = Collections.unmodifiableMap(fields);
    }
}

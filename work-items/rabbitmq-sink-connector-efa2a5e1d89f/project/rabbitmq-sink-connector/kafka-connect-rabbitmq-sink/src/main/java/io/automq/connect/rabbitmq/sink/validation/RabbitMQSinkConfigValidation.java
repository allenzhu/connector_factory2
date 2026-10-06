package io.automq.connect.rabbitmq.sink.validation;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import io.automq.connect.rabbitmq.common.RabbitMQConnectorConfig;
import io.automq.connect.rabbitmq.common.validation.RabbitMQConfigValidation;
import io.automq.connect.rabbitmq.sink.RabbitMQSinkConnectorConfig;
import java.io.IOException;
import java.util.Map;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class RabbitMQSinkConfigValidation {
    private static final Logger LOG = LoggerFactory.getLogger(RabbitMQSinkConfigValidation.class);

    private final ConfigDef configDef;
    private final Map<String, String> rawConfigs;

    public RabbitMQSinkConfigValidation(ConfigDef configDef, Map<String, String> rawConfigs) {
        this.configDef = configDef;
        this.rawConfigs = rawConfigs;
    }

    public Config validate() {
        Config result = new Config(configDef.validate(rawConfigs));
        if (RabbitMQConfigValidation.hasErrors(result)) {
            return result;
        }

        RabbitMQSinkConnectorConfig parsed;
        try {
            parsed = new RabbitMQSinkConnectorConfig(rawConfigs);
        } catch (ConfigException e) {
            RabbitMQConfigValidation.addError(result, RabbitMQSinkConnectorConfig.TOPIC_QUEUE_MAP_CONFIG,
                e.getMessage());
            return result;
        }

        try (Connection connection = parsed.connectionFactory().newConnection()) {
            validateExchange(result, connection, parsed.exchange());
            for (String queue : parsed.topicQueueMap().values().stream().distinct().toList()) {
                validateQueue(result, connection, queue);
            }
        } catch (Exception e) {
            LOG.error("Failed to validate RabbitMQ connection, host={}, port={}",
                parsed.getString(RabbitMQConnectorConfig.HOST_CONFIG),
                parsed.getInt(RabbitMQConnectorConfig.PORT_CONFIG), e);
            RabbitMQConfigValidation.addError(result, RabbitMQConnectorConfig.HOST_CONFIG,
                "RabbitMQ connection validation failed: " + e.getMessage());
        }
        return result;
    }

    private void validateExchange(Config result, Connection connection, String exchange) {
        try (Channel channel = connection.createChannel()) {
            if (channel == null) {
                throw new IOException("No RabbitMQ channel is available");
            }
            channel.exchangeDeclarePassive(exchange);
        } catch (Exception e) {
            LOG.error("RabbitMQ exchange validation failed, exchange={}", exchange, e);
            RabbitMQConfigValidation.addError(result, RabbitMQSinkConnectorConfig.DESTINATION_EXCHANGE_CONFIG,
                "RabbitMQ exchange is not accessible: " + exchange);
        }
    }

    private void validateQueue(Config result, Connection connection, String queue) {
        try (Channel channel = connection.createChannel()) {
            if (channel == null) {
                throw new IOException("No RabbitMQ channel is available");
            }
            channel.queueDeclarePassive(queue);
        } catch (Exception e) {
            LOG.error("RabbitMQ queue validation failed, queue={}", queue, e);
            RabbitMQConfigValidation.addError(result, RabbitMQSinkConnectorConfig.TOPIC_QUEUE_MAP_CONFIG,
                "RabbitMQ queue is not accessible: " + queue);
        }
    }
}

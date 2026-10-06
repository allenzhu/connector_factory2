package io.automq.connect.rabbitmq.common;

import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultSaslConfig;
import com.rabbitmq.client.SaslConfig;
import java.util.Map;
import javax.net.ssl.SSLContext;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.network.ConnectionMode;
import org.apache.kafka.common.security.ssl.SslFactory;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Common RabbitMQ connection and TLS configuration. */
public class RabbitMQConnectorConfig extends AbstractConfig {
    private static final Logger LOG = LoggerFactory.getLogger(RabbitMQConnectorConfig.class);

    public static final String USERNAME_CONFIG = "rabbitmq.username";
    public static final String PASSWORD_CONFIG = "rabbitmq.password";
    public static final String VIRTUAL_HOST_CONFIG = "rabbitmq.virtual.host";
    public static final String REQUESTED_CHANNEL_MAX_CONFIG = "rabbitmq.requested.channel.max";
    public static final String REQUESTED_FRAME_MAX_CONFIG = "rabbitmq.requested.frame.max";
    public static final String CONNECTION_TIMEOUT_CONFIG = "rabbitmq.connection.timeout.ms";
    public static final String HANDSHAKE_TIMEOUT_CONFIG = "rabbitmq.handshake.timeout.ms";
    public static final String SHUTDOWN_TIMEOUT_CONFIG = "rabbitmq.shutdown.timeout.ms";
    public static final String REQUESTED_HEARTBEAT_CONFIG = "rabbitmq.requested.heartbeat.seconds";
    public static final String AUTOMATIC_RECOVERY_ENABLED_CONFIG = "rabbitmq.automatic.recovery.enabled";
    public static final String TOPOLOGY_RECOVERY_ENABLED_CONFIG = "rabbitmq.topology.recovery.enabled";
    public static final String NETWORK_RECOVERY_INTERVAL_CONFIG = "rabbitmq.network.recovery.interval.ms";
    public static final String HOST_CONFIG = "rabbitmq.host";
    public static final String PORT_CONFIG = "rabbitmq.port";
    public static final String CONNECTION_SSL_CONFIG_PREFIX = "rabbitmq.https.";
    public static final String RABBITMQ_SECURITY_PROTOCOL_CONFIG = "rabbitmq.security.protocol";
    public static final String RABBITMQ_SASL_MECHANISM_CONFIG = "rabbitmq.sasl.mechanism";
    public static final String SASL_MECHANISM_PLAIN = "PLAIN";
    public static final String SASL_MECHANISM_EXTERNAL = "EXTERNAL";
    public static final String GROUP_CONNECTION = "Connection";

    public final String username = getString(USERNAME_CONFIG);
    public final Password password = getPassword(PASSWORD_CONFIG);
    public final String virtualHost = getString(VIRTUAL_HOST_CONFIG);
    public final int requestedChannelMax = getInt(REQUESTED_CHANNEL_MAX_CONFIG);
    public final int requestedFrameMax = getInt(REQUESTED_FRAME_MAX_CONFIG);
    public final int connectionTimeout = getInt(CONNECTION_TIMEOUT_CONFIG);
    public final int handshakeTimeout = getInt(HANDSHAKE_TIMEOUT_CONFIG);
    public final int shutdownTimeout = getInt(SHUTDOWN_TIMEOUT_CONFIG);
    public final int requestedHeartbeat = getInt(REQUESTED_HEARTBEAT_CONFIG);
    public final boolean automaticRecoveryEnabled = getBoolean(AUTOMATIC_RECOVERY_ENABLED_CONFIG);
    public final boolean topologyRecoveryEnabled = getBoolean(TOPOLOGY_RECOVERY_ENABLED_CONFIG);
    public final long networkRecoveryInterval = getInt(NETWORK_RECOVERY_INTERVAL_CONFIG);
    public final String host = getString(HOST_CONFIG);
    public final int port = getInt(PORT_CONFIG);
    public final String securityProtocol = getString(RABBITMQ_SECURITY_PROTOCOL_CONFIG);
    public final String saslMechanism = getString(RABBITMQ_SASL_MECHANISM_CONFIG);
    public final ConnectionFactory connectionFactory;

    public RabbitMQConnectorConfig(ConfigDef definition, Map<?, ?> originals) {
        super(definition, originals);
        connectionFactory = buildConnectionFactory();
    }

    public static ConfigDef config() {
        ConfigDef config = new ConfigDef()
            .define(
                HOST_CONFIG,
                ConfigDef.Type.STRING,
                "localhost",
                ConfigDef.Importance.HIGH,
                "The RabbitMQ host to connect to.",
                GROUP_CONNECTION,
                1,
                ConfigDef.Width.SHORT,
                HOST_CONFIG)
            .define(
                USERNAME_CONFIG,
                ConfigDef.Type.STRING,
                "guest",
                ConfigDef.Importance.HIGH,
                "The username to authenticate to RabbitMQ with.",
                GROUP_CONNECTION,
                2,
                ConfigDef.Width.SHORT,
                USERNAME_CONFIG)
            .define(
                PASSWORD_CONFIG,
                ConfigDef.Type.PASSWORD,
                new Password("guest"),
                ConfigDef.Importance.HIGH,
                "The password to authenticate to RabbitMQ with.",
                GROUP_CONNECTION,
                3,
                ConfigDef.Width.SHORT,
                PASSWORD_CONFIG)
            .define(
                VIRTUAL_HOST_CONFIG,
                ConfigDef.Type.STRING,
                "/",
                ConfigDef.Importance.HIGH,
                "The virtual host to use when connecting to the broker.",
                GROUP_CONNECTION,
                4,
                ConfigDef.Width.SHORT,
                VIRTUAL_HOST_CONFIG)
            .define(
                REQUESTED_CHANNEL_MAX_CONFIG,
                ConfigDef.Type.INT,
                2047,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.LOW,
                "Initially requested maximum channel number. Zero for unlimited.",
                GROUP_CONNECTION,
                5,
                ConfigDef.Width.SHORT,
                REQUESTED_CHANNEL_MAX_CONFIG)
            .define(
                REQUESTED_FRAME_MAX_CONFIG,
                ConfigDef.Type.INT,
                0,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.LOW,
                "Initially requested maximum frame size. Zero for unlimited.",
                GROUP_CONNECTION,
                6,
                ConfigDef.Width.SHORT,
                REQUESTED_FRAME_MAX_CONFIG)
            .define(
                CONNECTION_TIMEOUT_CONFIG,
                ConfigDef.Type.INT,
                60000,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.LOW,
                "Connection TCP establishment timeout in milliseconds.",
                GROUP_CONNECTION,
                7,
                ConfigDef.Width.SHORT,
                CONNECTION_TIMEOUT_CONFIG)
            .define(
                HANDSHAKE_TIMEOUT_CONFIG,
                ConfigDef.Type.INT,
                10000,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.LOW,
                "AMQP protocol handshake timeout in milliseconds.",
                GROUP_CONNECTION,
                8,
                ConfigDef.Width.SHORT,
                HANDSHAKE_TIMEOUT_CONFIG)
            .define(
                SHUTDOWN_TIMEOUT_CONFIG,
                ConfigDef.Type.INT,
                10000,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.LOW,
                "RabbitMQ consumer shutdown timeout in milliseconds.",
                GROUP_CONNECTION,
                9,
                ConfigDef.Width.SHORT,
                SHUTDOWN_TIMEOUT_CONFIG)
            .define(
                REQUESTED_HEARTBEAT_CONFIG,
                ConfigDef.Type.INT,
                60,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.LOW,
                "Requested RabbitMQ heartbeat timeout in seconds.",
                GROUP_CONNECTION,
                10,
                ConfigDef.Width.SHORT,
                REQUESTED_HEARTBEAT_CONFIG)
            .define(
                AUTOMATIC_RECOVERY_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                true,
                ConfigDef.Importance.LOW,
                "Enable automatic connection recovery.",
                GROUP_CONNECTION,
                11,
                ConfigDef.Width.SHORT,
                AUTOMATIC_RECOVERY_ENABLED_CONFIG)
            .define(
                TOPOLOGY_RECOVERY_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                true,
                ConfigDef.Importance.LOW,
                "Enable topology recovery.",
                GROUP_CONNECTION,
                12,
                ConfigDef.Width.SHORT,
                TOPOLOGY_RECOVERY_ENABLED_CONFIG)
            .define(
                NETWORK_RECOVERY_INTERVAL_CONFIG,
                ConfigDef.Type.INT,
                10000,
                ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.LOW,
                "RabbitMQ network recovery interval in milliseconds.",
                GROUP_CONNECTION,
                13,
                ConfigDef.Width.SHORT,
                NETWORK_RECOVERY_INTERVAL_CONFIG)
            .define(
                PORT_CONFIG,
                ConfigDef.Type.INT,
                5672,
                ConfigDef.Range.between(1, 65535),
                ConfigDef.Importance.MEDIUM,
                "The RabbitMQ port to connect to.",
                GROUP_CONNECTION,
                14,
                ConfigDef.Width.SHORT,
                PORT_CONFIG)
            .define(
                RABBITMQ_SECURITY_PROTOCOL_CONFIG,
                ConfigDef.Type.STRING,
                SecurityProtocol.PLAINTEXT.name(),
                ConfigDef.ValidString.in(SecurityProtocol.PLAINTEXT.name(), SecurityProtocol.SSL.name()),
                ConfigDef.Importance.MEDIUM,
                "Security protocol for RabbitMQ.",
                "Security",
                1,
                ConfigDef.Width.SHORT,
                RABBITMQ_SECURITY_PROTOCOL_CONFIG)
            .define(
                RABBITMQ_SASL_MECHANISM_CONFIG,
                ConfigDef.Type.STRING,
                SASL_MECHANISM_PLAIN,
                ConfigDef.ValidString.in(SASL_MECHANISM_PLAIN, SASL_MECHANISM_EXTERNAL),
                ConfigDef.Importance.MEDIUM,
                "SASL mechanism used to authenticate to RabbitMQ.",
                "Security",
                2,
                ConfigDef.Width.SHORT,
                RABBITMQ_SASL_MECHANISM_CONFIG);
        config.embed(CONNECTION_SSL_CONFIG_PREFIX, "Security", 3, new ConfigDef().withClientSslSupport());
        return config;
    }

    public final ConnectionFactory buildConnectionFactory() {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(host);
        factory.setPort(port);
        factory.setVirtualHost(virtualHost);
        factory.setRequestedChannelMax(requestedChannelMax);
        factory.setRequestedFrameMax(requestedFrameMax);
        factory.setConnectionTimeout(connectionTimeout);
        factory.setHandshakeTimeout(handshakeTimeout);
        factory.setShutdownTimeout(shutdownTimeout);
        factory.setRequestedHeartbeat(requestedHeartbeat);
        factory.setAutomaticRecoveryEnabled(automaticRecoveryEnabled);
        factory.setTopologyRecoveryEnabled(topologyRecoveryEnabled);
        factory.setNetworkRecoveryInterval(networkRecoveryInterval);
        if (SASL_MECHANISM_EXTERNAL.equalsIgnoreCase(saslMechanism)) {
            if (!SecurityProtocol.SSL.name().equalsIgnoreCase(securityProtocol)) {
                throw new ConnectException("rabbitmq.sasl.mechanism=EXTERNAL requires rabbitmq.security.protocol=SSL.");
            }
            if (!hasClientKeystore()) {
                throw new ConnectException("rabbitmq.sasl.mechanism=EXTERNAL requires a client keystore.");
            }
            LOG.info("Using SASL EXTERNAL; RabbitMQ username and password are ignored.");
            factory.setSaslConfig((SaslConfig) DefaultSaslConfig.EXTERNAL);
        } else {
            factory.setUsername(username);
            factory.setPassword(password.value());
        }
        if (SecurityProtocol.SSL.name().equalsIgnoreCase(securityProtocol)) {
            factory.useSslProtocol(sslContext(sslConfigs()));
        }
        return factory;
    }

    public Map<String, Object> sslConfigs() {
        return new ConfigDef().withClientSslSupport().parse(originalsWithPrefix(CONNECTION_SSL_CONFIG_PREFIX));
    }

    private boolean hasClientKeystore() {
        Map<String, Object> sslConfigs = sslConfigs();
        Object location = sslConfigs.get("ssl.keystore.location");
        Object pemKey = sslConfigs.get("ssl.keystore.key");
        boolean hasLocation = location != null && !location.toString().trim().isEmpty();
        boolean hasPemKey = pemKey instanceof Password
            && ((Password) pemKey).value() != null
            && !((Password) pemKey).value().trim().isEmpty();
        return hasLocation || hasPemKey;
    }

    public static SSLContext sslContext(Map<String, Object> sslConfigs) {
        SslFactory sslFactory = new SslFactory(ConnectionMode.CLIENT);
        sslFactory.configure(sslConfigs);
        Object engine;
        try {
            engine = SslFactory.class.getDeclaredMethod("sslEngineBuilder").invoke(sslFactory);
        } catch (Exception first) {
            try {
                engine = SslFactory.class.getDeclaredMethod("sslEngineFactory").invoke(sslFactory);
            } catch (Exception second) {
                throw new ConnectException("Failed to find Kafka SSL factory methods.", second);
            }
        }
        try {
            return (SSLContext) engine.getClass().getDeclaredMethod("sslContext").invoke(engine);
        } catch (Exception exception) {
            throw new ConnectException("Could not create SSLContext.", exception);
        }
    }
}

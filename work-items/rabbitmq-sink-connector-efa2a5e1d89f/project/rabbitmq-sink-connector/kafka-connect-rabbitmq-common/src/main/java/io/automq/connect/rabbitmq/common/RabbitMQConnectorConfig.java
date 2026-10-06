package io.automq.connect.rabbitmq.common;

import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DefaultSaslConfig;
import java.lang.reflect.Method;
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

public class RabbitMQConnectorConfig extends AbstractConfig {
    private static final Logger LOG = LoggerFactory.getLogger(RabbitMQConnectorConfig.class);

    public static final String HOST_CONFIG = "rabbitmq.host";
    public static final String PORT_CONFIG = "rabbitmq.port";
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
    public static final String CONNECTION_SSL_CONFIG_PREFIX = "rabbitmq.https.";
    public static final String SECURITY_PROTOCOL_CONFIG = "rabbitmq.security.protocol";
    public static final String SASL_MECHANISM_CONFIG = "rabbitmq.sasl.mechanism";
    public static final String SASL_MECHANISM_PLAIN = "PLAIN";
    public static final String SASL_MECHANISM_EXTERNAL = "EXTERNAL";

    public RabbitMQConnectorConfig(ConfigDef definition, Map<?, ?> originals) {
        super(definition, originals);
    }

    public static ConfigDef config() {
        ConfigDef config = new ConfigDef()
                                          .define(HOST_CONFIG,
                                              ConfigDef.Type.STRING,
                                              "localhost",
                                              ConfigDef.Importance.HIGH,
                                              "RabbitMQ host name or IP address.")
                                          .define(PORT_CONFIG,
                                              ConfigDef.Type.INT,
                                              5672,
                                              ConfigDef.Range.between(1,
                                                  65535),
                                              ConfigDef.Importance.MEDIUM,
                                              "RabbitMQ AMQP port.")
                                          .define(USERNAME_CONFIG,
                                              ConfigDef.Type.STRING,
                                              "guest",
                                              ConfigDef.Importance.HIGH,
                                              "RabbitMQ user name.")
                                          .define(PASSWORD_CONFIG,
                                              ConfigDef.Type.PASSWORD,
                                              new Password("guest"),
                                              ConfigDef.Importance.HIGH,
                                              "RabbitMQ password.")
                                          .define(VIRTUAL_HOST_CONFIG,
                                              ConfigDef.Type.STRING,
                                              "/",
                                              ConfigDef.Importance.HIGH,
                                              "RabbitMQ virtual host.")
                                          .define(REQUESTED_CHANNEL_MAX_CONFIG,
                                              ConfigDef.Type.INT,
                                              2047,
                                              ConfigDef.Range.atLeast(0),
                                              ConfigDef.Importance.LOW,
                                              "Requested maximum channel number; zero means unlimited.")
                                          .define(REQUESTED_FRAME_MAX_CONFIG,
                                              ConfigDef.Type.INT,
                                              0,
                                              ConfigDef.Range.atLeast(0),
                                              ConfigDef.Importance.LOW,
                                              "Requested maximum frame size; zero means unlimited.")
                                          .define(CONNECTION_TIMEOUT_CONFIG,
                                              ConfigDef.Type.INT,
                                              60000,
                                              ConfigDef.Range.atLeast(0),
                                              ConfigDef.Importance.LOW,
                                              "TCP connection timeout in milliseconds.")
                                          .define(HANDSHAKE_TIMEOUT_CONFIG,
                                              ConfigDef.Type.INT,
                                              10000,
                                              ConfigDef.Range.atLeast(0),
                                              ConfigDef.Importance.LOW,
                                              "AMQP handshake timeout in milliseconds.")
                                          .define(SHUTDOWN_TIMEOUT_CONFIG,
                                              ConfigDef.Type.INT,
                                              10000,
                                              ConfigDef.Range.atLeast(0),
                                              ConfigDef.Importance.LOW,
                                              "RabbitMQ client shutdown timeout in milliseconds.")
                                          .define(REQUESTED_HEARTBEAT_CONFIG,
                                              ConfigDef.Type.INT,
                                              60,
                                              ConfigDef.Range.atLeast(0),
                                              ConfigDef.Importance.LOW,
                                              "Requested heartbeat interval in seconds.")
                                          .define(AUTOMATIC_RECOVERY_ENABLED_CONFIG,
                                              ConfigDef.Type.BOOLEAN,
                                              true,
                                              ConfigDef.Importance.LOW,
                                              "Enable automatic RabbitMQ connection recovery.")
                                          .define(TOPOLOGY_RECOVERY_ENABLED_CONFIG, ConfigDef.Type.BOOLEAN, true,
                                              ConfigDef.Importance.LOW, "Enable RabbitMQ topology recovery.")
                                          .define(NETWORK_RECOVERY_INTERVAL_CONFIG,
                                              ConfigDef.Type.INT,
                                              10000,
                                              ConfigDef.Range.atLeast(0),
                                              ConfigDef.Importance.LOW,
                                              "RabbitMQ network recovery interval in milliseconds.")
                                          .define(SECURITY_PROTOCOL_CONFIG,
                                              ConfigDef.Type.STRING,
                                              SecurityProtocol.PLAINTEXT.name(),
                                              ConfigDef.ValidString.in(SecurityProtocol.PLAINTEXT.name(),
                                                  SecurityProtocol.SSL.name()),
                                              ConfigDef.Importance.MEDIUM,
                                              "RabbitMQ security protocol.")
                                          .define(SASL_MECHANISM_CONFIG, ConfigDef.Type.STRING, SASL_MECHANISM_PLAIN,
                                              ConfigDef.ValidString.in(SASL_MECHANISM_PLAIN, SASL_MECHANISM_EXTERNAL),
                                              ConfigDef.Importance.MEDIUM, "RabbitMQ SASL mechanism.");
        config.embed(CONNECTION_SSL_CONFIG_PREFIX, "Security", 0, new ConfigDef().withClientSslSupport());
        return config;
    }

    public final ConnectionFactory connectionFactory() {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(getString(HOST_CONFIG));
        factory.setPort(getInt(PORT_CONFIG));
        factory.setVirtualHost(getString(VIRTUAL_HOST_CONFIG));
        factory.setRequestedChannelMax(getInt(REQUESTED_CHANNEL_MAX_CONFIG));
        factory.setRequestedFrameMax(getInt(REQUESTED_FRAME_MAX_CONFIG));
        factory.setConnectionTimeout(getInt(CONNECTION_TIMEOUT_CONFIG));
        factory.setHandshakeTimeout(getInt(HANDSHAKE_TIMEOUT_CONFIG));
        factory.setShutdownTimeout(getInt(SHUTDOWN_TIMEOUT_CONFIG));
        factory.setRequestedHeartbeat(getInt(REQUESTED_HEARTBEAT_CONFIG));
        factory.setAutomaticRecoveryEnabled(getBoolean(AUTOMATIC_RECOVERY_ENABLED_CONFIG));
        factory.setTopologyRecoveryEnabled(getBoolean(TOPOLOGY_RECOVERY_ENABLED_CONFIG));
        factory.setNetworkRecoveryInterval(getInt(NETWORK_RECOVERY_INTERVAL_CONFIG));

        if (SASL_MECHANISM_EXTERNAL.equalsIgnoreCase(getString(SASL_MECHANISM_CONFIG))) {
            if (!SecurityProtocol.SSL.name().equals(getString(SECURITY_PROTOCOL_CONFIG))) {
                throw new ConnectException("rabbitmq.sasl.mechanism=EXTERNAL requires rabbitmq.security.protocol=SSL.");
            }
            if (!hasClientKeystore()) {
                throw new ConnectException("rabbitmq.sasl.mechanism=EXTERNAL requires a client keystore.");
            }
            factory.setSaslConfig(DefaultSaslConfig.EXTERNAL);
        } else {
            factory.setUsername(getString(USERNAME_CONFIG));
            factory.setPassword(getPassword(PASSWORD_CONFIG).value());
        }
        if (SecurityProtocol.SSL.name().equals(getString(SECURITY_PROTOCOL_CONFIG))) {
            factory.useSslProtocol(sslContext(sslConfigs()));
        }
        return factory;
    }

    public Map<String, Object> sslConfigs() {
        return new ConfigDef().withClientSslSupport().parse(originalsWithPrefix(CONNECTION_SSL_CONFIG_PREFIX));
    }

    private boolean hasClientKeystore() {
        Map<String, Object> ssl = sslConfigs();
        Object location = ssl.get("ssl.keystore.location");
        Object key = ssl.get("ssl.keystore.key");
        boolean hasLocation = location != null && !location.toString().trim().isEmpty();
        boolean hasKey = key instanceof Password password
            && password.value() != null
            && !password.value().trim().isEmpty();
        return hasLocation || hasKey;
    }

    public static SSLContext sslContext(Map<String, Object> sslConfigs) {
        SslFactory kafkaSslFactory = new SslFactory(ConnectionMode.CLIENT);
        kafkaSslFactory.configure(sslConfigs);
        Object sslEngineFactory = invokeNoArg(kafkaSslFactory, "sslEngineBuilder", "sslEngineFactory");
        Object sslContext = invokeNoArg(sslEngineFactory, "sslContext");
        if (sslContext instanceof SSLContext context) {
            return context;
        }
        throw new ConnectException("Kafka SslFactory returned an unexpected SSL context type.");
    }

    private static Object invokeNoArg(Object target, String... methodNames) {
        Exception lastFailure = null;
        for (String methodName : methodNames) {
            try {
                Method method = target.getClass().getDeclaredMethod(methodName);
                method.setAccessible(true);
                return method.invoke(target);
            } catch (ReflectiveOperationException | RuntimeException e) {
                lastFailure = e;
                LOG.debug("Unable to invoke SSL compatibility method {}", methodName, e);
            }
        }
        throw new ConnectException("Failed to access Kafka SSL compatibility method.", lastFailure);
    }
}

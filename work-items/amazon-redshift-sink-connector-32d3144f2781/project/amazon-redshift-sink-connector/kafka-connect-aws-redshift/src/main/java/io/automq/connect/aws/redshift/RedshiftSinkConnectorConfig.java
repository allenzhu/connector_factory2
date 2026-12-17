package io.automq.connect.aws.redshift;

import io.automq.connect.aws.redshift.jdbc.dialect.RedshiftDatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.utils.ConfigKeys;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.kafka.common.config.types.Password;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

public class RedshiftSinkConnectorConfig extends AbstractConfig {
    public static final String AWS_REDSHIFT_CONFIG_PREFIX = "aws.redshift.";
    public static final String DOMAIN_CONFIG = "aws.redshift.domain";
    public static final String DOMAIN_DISPLAY = "Domain";
    public static final String DOMAIN_DOC = "Domain of the leader of the cluster";
    public static final Object DOMAIN_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String PORT_CONFIG = "aws.redshift.port";
    public static final String PORT_DISPLAY = "Port";
    public static final String PORT_DOC = "Port number for incoming connections to the leader";
    public static final int PORT_DEFAULT = 5439;
    public static final String DATABASE_CONFIG = "aws.redshift.database";
    public static final String DATABASE_DISPLAY = "Database";
    public static final String DATABASE_DOC = "Name of the database on the cluster";
    public static final Object DATABASE_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String USERNAME_CONFIG = "aws.redshift.user";
    public static final String USERNAME_DISPLAY = "Username";
    public static final String USERNAME_DOC = "Username to authenticate with the database";
    public static final Object USERNAME_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String PASSWORD_CONFIG = "aws.redshift.password";
    public static final String PASSWORD_DISPLAY = "Password";
    public static final String PASSWORD_DOC = "Password to authenticate with the database";
    public static final Object PASSWORD_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String CONNECTION_GROUP = "Connection";
    public static final Map<String, Function<RedshiftSinkConnectorConfig, String>> OVERRIDES =
        Collections.unmodifiableMap(getOverrides());
    private final String domain = this.getString(DOMAIN_CONFIG);
    private final int port = this.getInt(PORT_CONFIG);
    private final String database = this.getString(DATABASE_CONFIG);
    private final String username = this.getString(USERNAME_CONFIG);
    private final Password password = this.getPassword(PASSWORD_CONFIG);
    private final int batchSize = this.getInt("batch.size");

    private static Map<String, Function<RedshiftSinkConnectorConfig, String>> getOverrides() {
        Map<String, Function<RedshiftSinkConnectorConfig, String>> result = new HashMap<>();
        result.put("connection.url", RedshiftSinkConnectorConfig::jdbcUrl);
        result.put("connection.password", RedshiftSinkConnectorConfig::password);
        result.put("connection.user", RedshiftSinkConnectorConfig::username);
        result.put("dialect.name", RedshiftSinkConnectorConfig::dialect);
        return result;
    }

    public RedshiftSinkConnectorConfig(Map<?, ?> originals) {
        super(config(), originals);
    }

    public static ConfigKeys getRedshiftSpecificConfigurations() {
        int orderInGroup = 0;
        ConfigKeys keys = new ConfigKeys();
        keys.define(DOMAIN_CONFIG)
            .type(Type.STRING)
            .defaultValue(DOMAIN_DEFAULT)
            .importance(Importance.HIGH)
            .documentation(DOMAIN_DOC)
            .group(CONNECTION_GROUP)
            .orderInGroup(orderInGroup++)
            .width(Width.LONG)
            .displayName(DOMAIN_DISPLAY);
        keys.define(PORT_CONFIG)
            .type(Type.INT)
            .defaultValue(PORT_DEFAULT)
            .validator(Range.between(0, 65535))
            .importance(Importance.MEDIUM)
            .documentation(PORT_DOC)
            .group(CONNECTION_GROUP)
            .orderInGroup(orderInGroup++)
            .width(Width.SHORT)
            .displayName(PORT_DISPLAY);
        keys.define(DATABASE_CONFIG)
            .type(Type.STRING)
            .defaultValue(DATABASE_DEFAULT)
            .importance(Importance.HIGH)
            .documentation(DATABASE_DOC)
            .group(CONNECTION_GROUP)
            .orderInGroup(orderInGroup++)
            .width(Width.MEDIUM)
            .displayName(DATABASE_DISPLAY);
        keys.define(USERNAME_CONFIG)
            .type(Type.STRING)
            .defaultValue(USERNAME_DEFAULT)
            .importance(Importance.HIGH)
            .documentation(USERNAME_DOC)
            .group(CONNECTION_GROUP)
            .orderInGroup(orderInGroup++)
            .width(Width.MEDIUM)
            .displayName(USERNAME_DISPLAY);
        keys.define(PASSWORD_CONFIG)
            .type(Type.PASSWORD)
            .defaultValue(PASSWORD_DEFAULT)
            .importance(Importance.HIGH)
            .documentation(PASSWORD_DOC)
            .group(CONNECTION_GROUP)
            .orderInGroup(orderInGroup++)
            .width(Width.MEDIUM)
            .displayName(PASSWORD_DISPLAY);
        return keys;
    }

    private static void addPassThroughConfigurations(ConfigDef target) {
        JdbcSinkConfig.CONFIG_DEF.configKeys().values().stream()
            .filter(configDef -> !OVERRIDES.containsKey(configDef.name))
            .forEach(target::define);
    }

    public static ConfigDef config() {
        ConfigDef result = new ConfigDef();
        getRedshiftSpecificConfigurations().addKeysTo(result, null);
        addPassThroughConfigurations(result);
        return result;
    }

    public Map<String, String> getJdbcConfig() {
        Map<String, String> originals = this.originalsStrings();
        Map<String, String> values = new HashMap<>();
        for (String key : JdbcSinkConfig.CONFIG_DEF.names()) {
            Function<RedshiftSinkConnectorConfig, String> override = OVERRIDES.get(key);
            String value = override == null ? originals.get(key) : override.apply(this);
            if (value != null) {
                values.put(key, value);
            }
        }
        return values;
    }

    public String domain() {
        return this.domain;
    }

    public int port() {
        return this.port;
    }

    public String database() {
        return this.database;
    }

    public String username() {
        return this.username;
    }

    public String password() {
        return this.password.value();
    }

    public String jdbcUrl() {
        return "jdbc:redshift://"
            + this.domain()
            + ":"
            + this.port()
            + "/"
            + this.database()
            + "?reWriteBatchedInserts=true&reWriteBatchedInsertsSize="
            + this.reWriteBatchedInsertsSize();
    }

    public String dialect() {
        return RedshiftDatabaseDialect.class.getSimpleName();
    }

    public String reWriteBatchedInsertsSize() {
        return String.valueOf(Integer.highestOneBit(this.batchSize));
    }

    public static void main(String[] args) {
        System.out.println(config().toEnrichedRst());
    }
}

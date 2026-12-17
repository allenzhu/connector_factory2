package io.automq.connect.aws.redshift;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialects;
import io.automq.connect.aws.redshift.jdbc.dialect.RedshiftDatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.util.DefaultJdbcCredentialsProvider;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.sink.SinkConnector;
import org.junit.jupiter.api.Test;

import java.sql.BatchUpdateException;
import java.sql.Driver;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.UUID;

class RedshiftSinkConnectorTest {
    private final RedshiftSinkConnector connector = new RedshiftSinkConnector();
    private final Map<String, String> settings =
        Map.of(
            "aws.redshift.domain", "example.invalid",
            "aws.redshift.database", "sample",
            "aws.redshift.user", "writer",
            "aws.redshift.password", UUID.randomUUID().toString(),
            "batch.size", "13",
            "auto.evolve", "true");

    @Test
    void loadsSinkAndVersion() {
        assertTrue(
            ServiceLoader.load(SinkConnector.class).stream()
                .anyMatch(provider -> provider.type().equals(RedshiftSinkConnector.class)));
        assertEquals(RedshiftSinkTask.class, connector.taskClass());
        assertEquals("1.2.12", connector.version());
        assertEquals(connector.version(), new RedshiftSinkTask().version());
        connector.start(settings);
        try {
            assertEquals(2, connector.taskConfigs(2).size());
            assertEquals(settings, connector.taskConfigs(1).get(0));
        } finally {
            connector.stop();
        }
    }

    @Test
    void discoversDriverAndDialects() {
        assertTrue(
            ServiceLoader.load(Driver.class).stream()
                .anyMatch(
                    provider ->
                        provider.type()
                            .getName()
                            .equals("com.amazon.redshift.Driver")));
        assertEquals(12, DatabaseDialects.registeredDialectProviders().size());
        assertTrue(
            DatabaseDialects.registeredDialectNames()
                .contains(RedshiftDatabaseDialect.class.getSimpleName()));
    }

    @Test
    void forwardsJdbcSettingsAndRoundsDownToPowerOfTwo() {
        var config = new RedshiftSinkConnectorConfig(settings);
        assertEquals(
            DefaultJdbcCredentialsProvider.class,
            config.getClass("jdbc.credentials.provider.class"));
        assertEquals(29, connector.config().names().size());
        var jdbc = config.getJdbcConfig();
        assertEquals(
            "jdbc:redshift://example.invalid:5439/sample?reWriteBatchedInserts=true&reWriteBatchedInsertsSize=8",
            jdbc.get("connection.url"));
        assertEquals("RedshiftDatabaseDialect", jdbc.get("dialect.name"));
        assertEquals("13", jdbc.get("batch.size"));
        assertEquals("true", jdbc.get("auto.evolve"));
        assertFalse(jdbc.containsKey("aws.redshift.password"));
    }

    @Test
    void rejectsInvalidPortsBeforeOpeningConnections() {
        var props = new java.util.HashMap<>(settings);
        props.put("aws.redshift.port", "65536");
        assertThrows(ConfigException.class, () -> new RedshiftSinkConnectorConfig(props));
        var validation = connector.validate(props);
        assertTrue(
            validation.configValues().stream()
                .anyMatch(
                    value ->
                        "aws.redshift.port".equals(value.name())
                            && !value.errorMessages().isEmpty()));
    }

    @Test
    void redactsSqlValuesAndKeepsStackTrace() {
        var failure = new BatchUpdateException("payload marker", "40001", 7, new int[]{1, -3});
        var safe = LogUtil.redactSensitiveData(failure);
        assertFalse(safe.toString().contains("payload marker"));
        assertEquals("40001", safe.getSQLState());
        assertEquals(7, safe.getErrorCode());
        assertArrayEquals(failure.getStackTrace(), safe.getStackTrace());
    }
}

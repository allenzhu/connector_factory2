package io.automq.connect.aws.redshift.jdbc.source;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigDef.Type;

import java.util.Map;

public class JdbcSourceTaskConfig extends JdbcSourceConnectorConfig {
    public static final String TABLES_CONFIG = "tables";
    private static final String TABLES_DOC = "List of tables for this task to watch for changes.";
    public static final String TABLES_FETCHED = "tables.fetched";
    public static final String ENGINE_SHUTDOWN_TIMEOUT = "engine.shutdown.timeout";
    public static final String ENGINE_SHUTDOWN_TIMEOUT_DOC =
        "Delay in seconds to wait for the engine to shutdown.";
    static ConfigDef config =
        baseConfigDef()
            .define(
                "tables",
                Type.LIST,
                Importance.HIGH,
                "List of tables for this task to watch for changes.")
            .defineInternal("tables.fetched", Type.BOOLEAN, false, Importance.HIGH)
            .defineInternal(
                "engine.shutdown.timeout",
                Type.INT,
                10,
                Range.between(0, 30),
                Importance.LOW,
                "Delay in seconds to wait for the engine to shutdown.");

    public JdbcSourceTaskConfig(Map<String, String> props) {
        super(config, props);
    }
}

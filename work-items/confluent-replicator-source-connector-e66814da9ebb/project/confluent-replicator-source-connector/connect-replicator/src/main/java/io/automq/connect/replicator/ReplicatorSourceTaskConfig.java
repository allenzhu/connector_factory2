package io.automq.connect.replicator;

import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;

public final class ReplicatorSourceTaskConfig extends ReplicatorSourceConnectorConfig {
    public static final String TASK_ID = "task.id";
    public static final String ASSIGNED_PARTITIONS = "assigned.partitions";

    private static final ConfigDef TASK_CONFIG_DEF = new ConfigDef(ReplicatorSourceConnectorConfig.CONFIG_DEF)
        .define(TASK_ID, ConfigDef.Type.STRING, "0", ConfigDef.Importance.HIGH,
            "Stable task identifier")
        .define(ASSIGNED_PARTITIONS, ConfigDef.Type.STRING, "", ConfigDef.Importance.HIGH,
            "Topic partitions assigned to this task");

    public ReplicatorSourceTaskConfig(Map<String, ?> values) {
        super(TASK_CONFIG_DEF, values);
    }

    public String taskId() {
        return getString(TASK_ID);
    }

    public String assignments() {
        return getString(ASSIGNED_PARTITIONS);
    }
}

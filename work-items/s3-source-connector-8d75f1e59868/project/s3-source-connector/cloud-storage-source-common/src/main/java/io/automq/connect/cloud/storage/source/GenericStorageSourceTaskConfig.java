package io.automq.connect.cloud.storage.source;

import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

public class GenericStorageSourceTaskConfig extends StorageSourceConnectorConfig {
    public static final String EARLIEST = "earliest";
    public static final String FILES_CONFIG = "files";
    private static final String FILES_DOC = "List of files for this task to upload";
    static ConfigDef config =
        GenericStorageSourceTaskConfig.config()
                                      .define(
                                          "earliest",
                                          ConfigDef.Type.STRING,
                                          ConfigDef.Importance.HIGH,
                                          "List of files for this task to upload")
                                      .define(
                                          "files",
                                          ConfigDef.Type.STRING,
                                          ConfigDef.Importance.HIGH,
                                          "List of files for this task to upload");

    public GenericStorageSourceTaskConfig(Map<String, String> props) {
        super(config, props);
    }
}

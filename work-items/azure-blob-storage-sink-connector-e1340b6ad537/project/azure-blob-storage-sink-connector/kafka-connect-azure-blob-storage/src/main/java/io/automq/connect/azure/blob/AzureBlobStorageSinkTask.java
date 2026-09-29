package io.automq.connect.azure.blob;

import io.automq.common.utils.Time;
import io.automq.connect.azure.blob.storage.AzureBlobStorage;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.automq.connect.azure.storage.AzureStorageSinkTask;
import io.automq.connect.utils.Version;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.partitioner.Partitioner;

import org.apache.kafka.connect.sink.SinkTaskContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

public class AzureBlobStorageSinkTask extends AzureStorageSinkTask<AzureBlobStorageSinkConnectorConfig> {
    private static Logger log = LoggerFactory.getLogger(AzureBlobStorageSinkTask.class);

    public AzureBlobStorageSinkTask() {
    }

    AzureBlobStorageSinkTask(
            AzureBlobStorageSinkConnectorConfig config,
            SinkTaskContext context,
            AzureBlobStorage storage,
            Partitioner<?> partitioner,
            Format<AzureStorageSinkConnectorConfig, String> format,
            Time time) {
        super(config, context, storage, partitioner, format, time);
    }

    @Override
    protected AzureBlobStorageSinkConnectorConfig createConfig(Map<String, String> props) {
        AzureBlobStorageSinkConnectorConfig config = new AzureBlobStorageSinkConnectorConfig(props);
        config.setConnectorVersion(this.version());
        return config;
    }

    public String version() {
        return Version.forClass(((Object) ((Object) this)).getClass());
    }
}

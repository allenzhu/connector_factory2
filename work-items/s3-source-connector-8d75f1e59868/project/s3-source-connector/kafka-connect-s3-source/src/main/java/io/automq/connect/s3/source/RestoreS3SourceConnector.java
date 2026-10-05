package io.automq.connect.s3.source;

import io.automq.connect.cloud.storage.source.RestoreStorageSourceConnector;
import io.automq.connect.cloud.storage.source.SourceStorage;
import io.automq.connect.utils.Version;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

public class RestoreS3SourceConnector extends RestoreStorageSourceConnector<S3SourceConnectorConfig> {
    private static Logger log = LoggerFactory.getLogger(S3SourceConnector.class);

    public ConfigDef config() {
        return S3SourceConnectorConfig.config();
    }

    protected S3SourceConnectorConfig createConfig(Map<String, String> props) {
        return new S3SourceConnectorConfig(props);
    }

    protected SourceStorage createStorage() {
        return S3Storage.createS3Storage((S3SourceConnectorConfig) this.config);
    }

    public Class<? extends Task> taskClass() {
        return RestoreS3SourceTask.class;
    }

    public String version() {
        return Version.forClass(((Object) ((Object) this)).getClass());
    }
}

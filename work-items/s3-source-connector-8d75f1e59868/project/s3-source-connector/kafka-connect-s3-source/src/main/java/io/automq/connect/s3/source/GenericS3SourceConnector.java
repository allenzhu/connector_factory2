package io.automq.connect.s3.source;

import io.automq.connect.cloud.storage.source.GenericStorageSourceConnector;
import io.automq.connect.cloud.storage.source.SourceStorage;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.util.RegexListTopicMapper;
import io.automq.connect.utils.Version;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

public class GenericS3SourceConnector extends GenericStorageSourceConnector<S3SourceConnectorConfig> {
    private static Logger log = LoggerFactory.getLogger(S3SourceConnector.class);

    public ConfigDef config() {
        return S3SourceConnectorConfig.config();
    }

    protected S3SourceConnectorConfig createConfig(Map<String, String> props) {
        S3SourceConnectorConfig config = new S3SourceConnectorConfig(props);
        new RegexListTopicMapper((StorageSourceConnectorConfig) config);
        return config;
    }

    protected SourceStorage createStorage() {
        return S3Storage.createS3Storage((S3SourceConnectorConfig) this.config);
    }

    public Class<? extends Task> taskClass() {
        return GenericS3SourceTask.class;
    }

    public String version() {
        return Version.forClass(((Object) ((Object) this)).getClass());
    }
}

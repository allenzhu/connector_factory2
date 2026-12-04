package io.automq.connect.s3.source;

import io.automq.connect.cloud.storage.source.CompositeSourceConnector;
import io.automq.connect.cloud.storage.source.StorageSourceConnector;
import io.automq.connect.utils.validators.all.ConfigValidation;

import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

public class S3SourceConnector extends CompositeSourceConnector {
    protected StorageSourceConnector newGenericSourceConnector() {
        return new GenericS3SourceConnector();
    }

    protected StorageSourceConnector newRestoreSourceConnector() {
        return new RestoreS3SourceConnector();
    }

    protected ConfigValidation configValidator(Map<String, String> connectorConfigs) {
        return new S3SourceConnectorValidation(connectorConfigs);
    }

    public ConfigDef config() {
        return S3SourceConnectorConfig.config();
    }
}

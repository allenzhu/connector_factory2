package io.automq.connect.s3.source;

import io.automq.connect.cloud.storage.source.SourceStorage;
import io.automq.connect.cloud.storage.source.StorageSourceTask;
import io.automq.connect.utils.Version;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

public class RestoreS3SourceTask extends StorageSourceTask<S3SourceConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(RestoreS3SourceTask.class);

    public RestoreS3SourceTask() {
    }

    protected RestoreS3SourceTask(Map<String, String> settings, SourceStorage storage) {
        super(settings, storage);
    }

    protected S3SourceConnectorConfig createConfig(Map<String, String> props) {
        return new S3SourceConnectorConfig(props);
    }

    protected SourceStorage createStorage() {
        return S3Storage.createS3Storage((S3SourceConnectorConfig) this.config);
    }

    public String version() {
        return Version.forClass(((Object) ((Object) this)).getClass());
    }
}

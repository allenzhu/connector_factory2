package io.automq.connect.s3.source;

import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorValidation;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.config.ConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Objects;

public class S3SourceConnectorValidation extends StorageSourceConnectorValidation {
    protected S3Storage storage;
    private static final Logger log = LoggerFactory.getLogger(S3SourceConnectorValidation.class);
    private S3SourceConnectorConfig config;
    private final S3StorageFactory s3StorageFactory;

    public S3SourceConnectorValidation(Map<String, String> configs) {
        this(configs, S3Storage::createS3Storage);
    }

    public S3SourceConnectorValidation(
        Map<String, String> configs, S3StorageFactory s3StorageFactory) {
        super(S3SourceConnectorConfig.config(), configs);
        this.s3StorageFactory = Objects.requireNonNull(s3StorageFactory);
        try {
            this.config = new S3SourceConnectorConfig(this.originals());
        } catch (ConfigException configException) {
            // empty catch block
        }
    }

    protected void performConnectorValidation() {
        log.debug("Constructing connector configuration object.");
        if (this.config == null) {
            return;
        }
        if (this.config.mode().equals((Object) StorageSourceConnectorConfig.Mode.GENERIC)
            && !this.validateTopicRegex()) {
            return;
        }
        if (!this.validateBucketName()) {
            return;
        }
        if (!this.validateS3AccessStyle()) {
            return;
        }
        if (!this.validateClientCreation()) {
            return;
        }
        if (!this.validateS3ReadPermissions()) {
            return;
        }
    }

    private boolean validateBucketName() {
        log.info("Validating bucket name");
        if (StringUtils.isBlank((CharSequence) this.config.bucketName())) {
            log.error("Bucket name is empty");
            this.recordError("Bucket name cannot be empty", "s3.bucket.name");
            return false;
        }
        if (this.config.bucketName().endsWith("/")) {
            log.error("Bucket name ends with /");
            this.recordError("Bucket name cannot end with a '/'", "s3.bucket.name");
            return false;
        }
        return true;
    }

    private boolean validateTopicRegex() {
        if (this.config.getTopicRegexList().isEmpty()) {
            this.recordErrors(
                "topic.regex.list cannot be empty when the connector runs in  GENERIC mode.",
                new String[]{"topic.regex.list"});
            log.error("topic.regex.list can not be empty for GENERIC mode");
            return false;
        }
        return true;
    }

    private boolean validateS3AccessStyle() {
        log.info("Validating that accelerated mode and path style access are not both enabled.");
        if (this.config.wanModeEnabled() && this.config.pathStyleAccess()) {
            String[] stringArray = new String[2];
            stringArray[0] = "s3.wan.mode";
            stringArray[1] = "s3.path.style.access";
            this.recordErrors(
                "Both accelerate mode and path style access are enabled. These configs"
                    + " (s3.wan.mode and s3.path.style.access) are mutually exclusive and"
                    + " cannot be enabled together. Please disable one of them.",
                stringArray);
            log.error(
                "Found invalid config combination of accelerated mode and path style access.");
            return false;
        }
        return true;
    }

    protected boolean validateClientCreation() {
        try {
            log.info("Validating creation of S3 client for connector.");
            this.storage = this.s3StorageFactory.createS3Storage(this.config);
        } catch (Exception e) {
            log.error("Unable to create S3 client with the provided configuration.", (Throwable) e);
            if (this.config.shouldUseAwsCreds()) {
                this.recordErrors(
                    "Unable to create S3 client with configs provided. Check that all aws"
                        + " configs provided are valid.",
                    new String[]{"aws.secret.access.key", "aws.access.key.id"});
            } else {
                this.recordErrors(
                    "Unable to create S3 client with configs provided. Check that all aws"
                        + " configs provided are valid.",
                    new String[]{"s3.credentials.provider.class"});
            }
            return false;
        }
        return true;
    }

    protected boolean validateS3ReadPermissions() {
        try {
            log.info("Validating that S3 client can read objects from the configured bucket.");
            this.storage.listUpToMaxObjects(
                this.config.getTopicsDir(), null, this.config.getExtension(), 1);
        } catch (Exception e) {
            log.error(
                "Unable to read objects using the configured S3 credentials, bucket, and path.",
                (Throwable) e);
            if (this.config.shouldUseAwsCreds()) {
                this.recordErrors(
                    "Unable to read S3 objects at the configured bucket and path.",
                    new String[]{
                        "aws.secret.access.key",
                        "aws.access.key.id",
                        "s3.bucket.name",
                        "topics.dir"
                    });
            } else {
                this.recordErrors(
                    "Unable to read S3 objects with the provided bucket and path.",
                    new String[]{
                        "s3.credentials.provider.class", "s3.bucket.name", "topics.dir"
                    });
            }
            return false;
        }
        return true;
    }

    static interface S3StorageFactory {
        public S3Storage createS3Storage(S3SourceConnectorConfig var1);
    }
}

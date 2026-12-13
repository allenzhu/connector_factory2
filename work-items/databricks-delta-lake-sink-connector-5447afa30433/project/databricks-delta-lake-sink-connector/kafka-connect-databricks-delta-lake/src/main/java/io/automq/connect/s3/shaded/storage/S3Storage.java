package io.automq.connect.s3.shaded.storage;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.PredefinedClientConfigurations;
import com.amazonaws.SdkClientException;
import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.regions.Regions;
import com.amazonaws.retry.PredefinedBackoffStrategies;
import com.amazonaws.retry.PredefinedRetryPolicies;
import com.amazonaws.retry.RetryPolicy;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;
import com.amazonaws.services.s3.model.ObjectListing;
import com.amazonaws.services.s3.model.ObjectTagging;
import com.amazonaws.services.s3.model.SetObjectTaggingRequest;
import com.amazonaws.services.s3.model.Tag;
import io.automq.connect.s3.shaded.S3SinkConnectorConfig;
import io.automq.connect.s3.shaded.format.parquet.ParquetFormat;
import io.automq.connect.s3.shaded.util.S3ProxyConfig;
import io.automq.connect.s3.shaded.util.Version;
import io.automq.connect.storage.Storage;
import io.automq.connect.storage.common.util.StringUtils;
import java.io.OutputStream;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.avro.file.SeekableInput;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class S3Storage implements Storage<S3SinkConnectorConfig, ObjectListing> {
    private static final Logger log = LoggerFactory.getLogger(S3Storage.class);
    private final String url;
    private final String bucketName;
    private final AmazonS3 s3;
    private final S3SinkConnectorConfig conf;
    private static final String VERSION_FORMAT = "APN/1.0 Confluent/1.0 KafkaS3Connector/%s";

    public S3Storage(S3SinkConnectorConfig conf, String url) {
        this.url = url;
        this.conf = conf;
        this.bucketName = conf.getBucketName();
        this.s3 = this.newS3Client(conf);
    }

    public AmazonS3 newS3Client(S3SinkConnectorConfig config) {
        log.info("Creating S3 client.");
        ClientConfiguration clientConfiguration = this.newClientConfiguration(config);
        AmazonS3ClientBuilder builder =
                (AmazonS3ClientBuilder)
                        ((AmazonS3ClientBuilder)
                                ((AmazonS3ClientBuilder)
                                        ((AmazonS3ClientBuilder)
                                                AmazonS3ClientBuilder
                                                        .standard()
                                                        .withAccelerateModeEnabled(
                                                                config
                                                                        .getBoolean(
                                                                                "s3.wan.mode")))
                                                .withPathStyleAccessEnabled(
                                                        config.getBoolean(
                                                                "s3.path.style.access.enabled")))
                                        .withCredentials(
                                                this.newCredentialsProvider(config)))
                                .withClientConfiguration(clientConfiguration);
        String region = config.getString("s3.region");
        builder =
                StringUtils.isBlank(this.url)
                        ? ("us-east-1".equals(region)
                        ? (AmazonS3ClientBuilder) builder.withRegion(Regions.US_EAST_1)
                        : (AmazonS3ClientBuilder) builder.withRegion(region))
                        : (AmazonS3ClientBuilder)
                        builder.withEndpointConfiguration(
                                new AwsClientBuilder.EndpointConfiguration(
                                        this.url, region));
        log.info("S3 client created");
        return (AmazonS3) builder.build();
    }

    public S3Storage(S3SinkConnectorConfig conf, String url, String bucketName, AmazonS3 s3) {
        this.url = url;
        this.conf = conf;
        this.bucketName = bucketName;
        this.s3 = s3;
    }

    public ClientConfiguration newClientConfiguration(S3SinkConnectorConfig config) {
        String version = String.format(VERSION_FORMAT, Version.getVersion());
        ClientConfiguration clientConfiguration = PredefinedClientConfigurations.defaultConfig();
        clientConfiguration
                .withUserAgentPrefix(version)
                .withRetryPolicy(this.newFullJitterRetryPolicy(config));
        if (StringUtils.isNotBlank(config.getString("s3.proxy.url"))) {
            S3ProxyConfig proxyConfig = new S3ProxyConfig(config);
            clientConfiguration
                    .withProtocol(proxyConfig.protocol())
                    .withProxyHost(proxyConfig.host())
                    .withProxyPort(proxyConfig.port())
                    .withProxyUsername(proxyConfig.user())
                    .withProxyPassword(proxyConfig.pass());
        }
        clientConfiguration.withUseExpectContinue(config.useExpectContinue());
        return clientConfiguration;
    }

    protected RetryPolicy newFullJitterRetryPolicy(S3SinkConnectorConfig config) {
        PredefinedBackoffStrategies.FullJitterBackoffStrategy backoffStrategy =
                new PredefinedBackoffStrategies.FullJitterBackoffStrategy(
                        config.getLong("s3.retry.backoff.ms").intValue(),
                        S3SinkConnectorConfig.S3_RETRY_MAX_BACKOFF_TIME_MS);
        RetryPolicy retryPolicy =
                new RetryPolicy(
                        PredefinedRetryPolicies.DEFAULT_RETRY_CONDITION,
                        backoffStrategy,
                        this.conf.getS3PartRetries(),
                        false);
        log.info("Created a retry policy for the connector");
        return retryPolicy;
    }

    protected AWSCredentialsProvider newCredentialsProvider(S3SinkConnectorConfig config) {
        log.info(
                "Returning new credentials provider based on the configured credentials provider"
                        + " class");
        return config.getCredentialsProvider();
    }

    @Override
    public boolean exists(String name) {
        return StringUtils.isNotBlank(name) && this.s3.doesObjectExist(this.bucketName, name);
    }

    public boolean bucketExists() {
        return StringUtils.isNotBlank(this.bucketName)
                && this.s3.doesBucketExistV2(this.bucketName);
    }

    @Override
    public boolean create(String name) {
        throw new UnsupportedOperationException();
    }

    @Override
    public OutputStream create(String path, S3SinkConnectorConfig conf, boolean overwrite) {
        return this.create(path, overwrite, this.conf.getClass("format.class"));
    }

    public S3OutputStream create(String path, boolean overwrite, Class<?> formatClass) {
        log.info("Creating S3 output stream.");
        if (!overwrite) {
            log.debug(
                    "Creating a file without overwriting is not currently supported in S3"
                            + " Connector");
            throw new UnsupportedOperationException(
                    "Creating a file without overwriting is not currently supported in S3"
                            + " Connector");
        }
        if (StringUtils.isBlank(path)) {
            log.debug("Path can not be empty!");
            throw new IllegalArgumentException("Path can not be empty!");
        }
        if (ParquetFormat.class.isAssignableFrom(formatClass)) {
            log.info(
                    "Create S3ParquetOutputStream for bucket '{}' key '{}'",
                    (Object) this.conf.getBucketName(),
                    (Object) path);
            return new S3ParquetOutputStream(path, this.conf, this.s3);
        }
        return new S3OutputStream(path, this.conf, this.s3);
    }

    @Override
    public OutputStream append(String filename) {
        throw new UnsupportedOperationException();
    }

    @Override
    public void delete(String name) {
        if (this.bucketName.equals(name)) {
            return;
        }
        this.s3.deleteObject(this.bucketName, name);
    }

    @Override
    public void close() {
    }

    public void addTags(String fileName, Map<String, String> tags) throws SdkClientException {
        ObjectTagging objectTagging =
                new ObjectTagging(
                        tags.entrySet().stream()
                                .map(e -> new Tag((String) e.getKey(), (String) e.getValue()))
                                .collect(Collectors.toList()));
        this.s3.setObjectTagging(
                new SetObjectTaggingRequest(this.bucketName, fileName, objectTagging));
    }

    @Override
    public ObjectListing list(String path) {
        return this.s3.listObjects(this.bucketName, path);
    }

    @Override
    public S3SinkConnectorConfig conf() {
        return this.conf;
    }

    @Override
    public String url() {
        return this.url;
    }

    @Override
    public SeekableInput open(String path, S3SinkConnectorConfig conf) {
        log.debug("File reading is not currently supported in S3 Connector");
        throw new UnsupportedOperationException(
                "File reading is not currently supported in S3 Connector");
    }
}

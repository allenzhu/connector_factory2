package io.automq.connect.gcs.storage;

import com.google.api.gax.paging.Page;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.api.gax.rpc.HeaderProvider;
import com.google.auth.Credentials;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import io.automq.connect.gcs.GcsSinkConnectorConfig;
import io.automq.connect.gcs.format.parquet.ParquetFormat;
import io.automq.connect.gcs.util.Version;
import io.confluent.connect.storage.common.util.StringUtils;
import java.io.OutputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import org.apache.avro.file.SeekableInput;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.threeten.bp.Duration;

public class GcsStorage implements io.confluent.connect.storage.Storage<GcsSinkConnectorConfig, Page<Blob>> {
    private static final Logger log = LoggerFactory.getLogger(GcsStorage.class);
    private static final String USER_AGENT_HEADER_KEY = "user-agent";
    private final String url;
    private final String bucketName;
    private final Storage gcs;
    private final GcsSinkConnectorConfig conf;
    private static final String USER_AGENT_TAG_PREFIX_PLATFORM = "Confluent Platform";
    public static final String USER_AGENT_HEADER_FORMAT = "%s (GPN: Confluent;) Google Cloud Storage Sink/%s";

    public GcsStorage(GcsSinkConnectorConfig conf, String url) {
        this.url = url;
        this.conf = conf;
        this.bucketName = conf.getBucketName();
        this.gcs = this.newGcsClient(conf);
    }

    protected RetrySettings getRetrySettings(GcsSinkConnectorConfig config) {
        int maxRetryAttempts = config.getInt("gcs.part.retries");
        long maxRetryBackoff = GcsSinkConnectorConfig.GCS_RETRY_MAX_BACKOFF_TIME_MS;
        long initialRetryBackoff = config.getLong("gcs.retry.backoff.ms");
        return RetrySettings.newBuilder()
                            .setTotalTimeout(Duration.ofMillis((long)(maxRetryBackoff * (long)maxRetryAttempts)))
                            .setInitialRetryDelay(Duration.ofMillis((long)initialRetryBackoff))
                            .setMaxRetryDelay(Duration.ofMillis((long)maxRetryBackoff))
                            .setMaxAttempts(maxRetryAttempts)
                            .build();
    }

    public Storage newGcsClient(GcsSinkConnectorConfig config) {
        StorageOptions.Builder builder = StorageOptions.newBuilder();
        builder.setRetrySettings(this.getRetrySettings(config));
        HeaderProvider userAgentHeaderProvider = this.getUserAgentHeaderProvider();
        builder.setHeaderProvider(userAgentHeaderProvider);
        try {
            Credentials credentials = config.getCredentials();
            if (credentials != null) {
                builder.setCredentials(credentials);
            }
        }
        catch (Exception e) {
            log.error("Failed to get Google credentials", e);
            throw e;
        }
        return (Storage)builder.build().getService();
    }

    private HeaderProvider getUserAgentHeaderProvider() {
        String userAgent = USER_AGENT_TAG_PREFIX_PLATFORM;
        try {
            userAgent = System.getProperty("confluent.user.agent.tag.prefix", USER_AGENT_TAG_PREFIX_PLATFORM);
        }
        catch (Exception e) {
            log.warn(
                "Exception occured while finding user agent prefix, defaulting to Confluent Platform",
                (Throwable)e
            );
        }
        try {
            userAgent = URLDecoder.decode(userAgent, StandardCharsets.UTF_8.name());
        }
        catch (Exception e) {
            log.warn("Exception occured while decoding user agent prefix", (Throwable)e);
        }
        log.info("Final user agent prefix: {}", (Object)userAgent);
        return FixedHeaderProvider.create(
            (String[])new String[]{
                USER_AGENT_HEADER_KEY,
                String.format(USER_AGENT_HEADER_FORMAT, userAgent, Version.getVersion())
            }
        );
    }

    public GcsStorage(GcsSinkConnectorConfig conf, String url, String bucketName, Storage gcs) {
        this.url = url;
        this.conf = conf;
        this.bucketName = bucketName;
        this.gcs = gcs;
    }

    public boolean exists(String name) {
        return StringUtils.isNotBlank((String)name)
            && this.gcs.get(
            this.bucketName,
            name,
            new Storage.BlobGetOption[]{
                Storage.BlobGetOption.fields((Storage.BlobField[])new Storage.BlobField[0])
            }
        ) != null;
    }

    public boolean bucketExists() {
        return StringUtils.isNotBlank((String)this.bucketName)
            && this.gcs.get(
            this.bucketName,
            new Storage.BucketGetOption[]{
                Storage.BucketGetOption.fields((Storage.BucketField[])new Storage.BucketField[0])
            }
        ) != null;
    }

    public boolean create(String name) {
        throw new UnsupportedOperationException();
    }

    public OutputStream create(String path, GcsSinkConnectorConfig conf, boolean overwrite) {
        return this.create(path, overwrite);
    }

    public GcsOutputStream create(String path, boolean overwrite) {
        if (!overwrite) {
            throw new UnsupportedOperationException(
                "Creating a file without overwriting is not currently "
                    + "supported in Gcs Connector"
            );
        }
        if (StringUtils.isBlank((String)path)) {
            throw new IllegalArgumentException("Path can not be empty!");
        }
        if (ParquetFormat.class.isAssignableFrom(this.conf.getClass("format.class"))) {
            return new GcsParquetOutputStream(path, this.conf, this.gcs);
        }
        return new GcsOutputStream(path, this.conf, this.gcs);
    }

    public OutputStream append(String filename) {
        throw new UnsupportedOperationException();
    }

    public void delete(String name) {
        if (this.bucketName.equals(name)) {
            return;
        }
        this.gcs.delete(this.bucketName, name, new Storage.BlobSourceOption[0]);
    }

    public void close() {
    }

    public Page<Blob> list(String path) {
        return this.gcs.list(
            this.bucketName,
            new Storage.BlobListOption[]{
                Storage.BlobListOption.currentDirectory(),
                Storage.BlobListOption.prefix((String)path)
            }
        );
    }

    public GcsSinkConnectorConfig conf() {
        return this.conf;
    }

    public String url() {
        return this.url;
    }

    public SeekableInput open(String path, GcsSinkConnectorConfig conf) {
        throw new UnsupportedOperationException("File reading is not currently supported in GCS Connector");
    }
}

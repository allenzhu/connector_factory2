package io.automq.connect.s3.source;

import io.automq.connect.cloud.storage.source.StorageObjectFormat;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.s3.format.avro.AvroFormat;
import io.automq.connect.s3.format.bytearray.ByteArrayFormat;
import io.automq.connect.s3.format.json.JsonFormat;
import io.automq.connect.s3.format.string.StringFormat;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.validators.Validators;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.Configurable;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class S3SourceConnectorConfig extends StorageSourceConnectorConfig {
    public static final String S3_POLL_INTERVAL_MS_CONFIG = "s3.poll.interval.ms";
    public static final String S3_BUCKET_CONFIG = "s3.bucket.name";
    public static final String S3_BUCKET_DOC = "The S3 bucket to read records from.";
    public static final String S3_BUCKET_DISPLAY = "S3 Bucket";
    public static final Object S3_BUCKET_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String REGION_CONFIG = "s3.region";
    public static final String REGION_DOC = "The AWS region to be used by the connector.";
    public static final String REGION_DEFAULT = Region.US_WEST_2.id();
    public static final String REGION_DISPLAY = "AWS Region";
    public static final String CREDENTIALS_PROVIDER_CONFIG_PREFIX = "s3.credentials.provider.";
    public static final String CREDENTIALS_PROVIDER_CLASS_CONFIG = "s3.credentials.provider.class";
    public static final Class<? extends AwsCredentialsProvider> CREDENTIALS_PROVIDER_CLASS_DEFAULT =
        DefaultCredentialsProvider.class;
    public static final String CREDENTIALS_PROVIDER_CLASS_DOC =
        "Credentials provider or provider chain to use for authentication to AWS. By default"
            + " the connector uses 'DefaultCredentialsProvider'.";
    public static final String CREDENTIALS_PROVIDER_CLASS_DISPLAY =
        "AWS Credentials Provider Class";
    public static final String AWS_ACCESS_KEY_ID_CONFIG = "aws.access.key.id";
    public static final String AWS_ACCESS_KEY_ID_DEFAULT = "";
    public static final String AWS_ACCESS_KEY_ID_DOC =
        "The AWS Access Key ID used to connect to S3. If specified, this will be used over the"
            + " credentials provider chain.";
    public static final String AWS_ACCESS_KEY_ID_DISPLAY = "AWS Access Key ID";
    public static final String AWS_SECRET_ACCESS_KEY_CONFIG = "aws.secret.access.key";
    public static final Password AWS_SECRET_ACCESS_KEY_DEFAULT = new Password(null);
    public static final String AWS_SECRET_ACCESS_KEY_DOC =
        "The AWS Secret Access Key used to connect to S3. If specified, this will be used over"
            + " the credentials provider chain.";
    public static final String AWS_SECRET_ACCESS_KEY_DISPLAY = "AWS Secret Access Key";
    public static final String S3_PART_RETRIES_CONFIG = "s3.part.retries";
    public static final String S3_PART_RETRIES_DOC =
        " Maximum number of retry attempts for failed requests. Zero means no retries. The"
            + " actual number of attempts is determined by the S3 client based on multiple"
            + " factors, including, but not limited to the value of this parameter, the type of"
            + " exception that occurred, throttling settings of the underlying S3 client, and"
            + " etc.";
    public static final int S3_PART_RETRIES_DEFAULT = 3;
    public static final String S3_PART__RETRIES_DISPLAY = "S3 Part Upload Retries";
    public static final String S3_RETRY_BACKOFF_CONFIG = "s3.retry.backoff.ms";
    public static final String S3_RETRY_BACKOFF_DOC =
        "How long to wait in milliseconds before attempting the first retry of a failed S3"
            + " request. Upon a failure, this connector may wait up to twice as long as the"
            + " previous wait, up to the maximum number of retries. This avoids retrying in a"
            + " tight loop under failure scenarios.";
    public static final int S3_RETRY_BACKOFF_DEFAULT = 200;
    public static final int S3_RETRY_MAX_BACKOFF_TIME_MS = (int) TimeUnit.HOURS.toMillis(24L);
    public static final String S3_RETRY_BACKOFF_MS_DISPLAY = "Retry Backoff (ms)";
    public static final String PATH_STYLE_ACCESS_CONFIG = "s3.path.style.access";
    public static final boolean PATH_STYLE_ACCESS_DEFAULT = true;
    public static final String PATH_STYLE_ACCESS_DOC = "Whether to use s3 path-style access.";
    public static final String PATH_STYLE_DISPLAY = "S3 Path-style Access";
    public static final String WAN_MODE_CONFIG = "s3.wan.mode";
    public static final String WAN_MODE_DOC = "Use the S3 accelerated endpoint.";
    public static final boolean WAN_MODE_DEFAULT = false;
    public static final String WAN_MODE_DISPLAY = "S3 Accelerated Endpoint";
    public static final String USE_HTTP_EXPECT_CONTINUE_CONFIG = "s3.http.send.expect.continue";
    public static final String USE_HTTP_EXPECT_CONTINUE_DOC =
        "Enable/disable use of the HTTP/1.1 handshake using EXPECT: 100-CONTINUE during"
            + " multi-part upload. If true, the client waits for a 100 (CONTINUE) response"
            + " before sending the request body. If false, the client uploads the entire"
            + " request body without checking if the server is willing to accept the request.";
    public static final boolean USE_HTTP_EXPECT_CONTINUE_DEFAULT = true;
    public static final String USE_HTTP_EXPECT_CONTINUE_DISPLAY = "Send Expect Continue Request";
    public static final String SSEA_CONFIG = "s3.ssea.name";
    public static final String SSEA_DOC = "The S3 server-side encryption algorithm.";
    public static final String SSEA_DEFAULT = "";
    public static final String SSEA_DISPLAY = "S3 Server Side Encryption Algorithm";
    public static final String SSE_CUSTOMER_KEY_CONFIG = "s3.sse.customer.key";
    public static final String SSE_CUSTOMER_KEY_DOC =
        "The S3 Server-Side Encryption customer-provided key (SSE-C).";
    public static final Password SSE_CUSTOMER_KEY_DEFAULT = null;
    public static final String SSE_CUSTOMER_KEY_DISPLAY =
        "S3 Server Side Encryption Customer-Provided Key (SSE-C)";
    public static final String S3_PROXY_URL_CONFIG = "s3.proxy.url";
    public static final String S3_PROXY_URL_DOC =
        "S3 Proxy settings encoded in URL syntax. This property is meant to be used only if you"
            + " need to access S3 through a proxy.";
    public static final String S3_PROXY_URL_DEFAULT = "";
    public static final String S3_PROXY_URL_DISPLAY = "S3 Proxy Url";
    public static final String S3_PROXY_USER_CONFIG = "s3.proxy.username";
    public static final String S3_PROXY_USER_DOC =
        "S3 Proxy User. This property is meant to be used only if you need to access S3 through"
            + " a proxy. Using ``s3.proxy.username`` instead of embedding the username and"
            + " password in ``s3.proxy.url`` allows the password to be hidden in the logs.";
    public static final String S3_PROXY_USER_DEFAULT = null;
    public static final String S3_PROXY_USER_DISPLAY = "S3 Proxy User";
    public static final String S3_PROXY_PASS_CONFIG = "s3.proxy.password";
    public static final String S3_PROXY_PASS_DOC =
        "S3 Proxy Password. This property is meant to be used only if you need to access S3"
            + " through a proxy. Using ``s3.proxy.password`` instead of embedding the username"
            + " and password in ``s3.proxy.url`` allows the password to be hidden in the logs.";
    public static final Password S3_PROXY_PASS_DEFAULT = null;
    public static final String S3_PROXY_PASS_DISPLAY = "S3 Proxy Password";
    private static final String PROXY_GROUP = "Proxy";
    private static final String S3_GROUP = "S3";
    private static final Logger log = LoggerFactory.getLogger(S3SourceConnectorConfig.class);
    private static final Collection<Object> FORMAT_CLASS_VALID_VALUES =
        Arrays.asList(
            AvroFormat.class, JsonFormat.class, ByteArrayFormat.class, StringFormat.class);
    private static final String KMS_ENCRYPTION_MODE = "KMS";
    private static final String AES256_ENCRYPTION_MODE = "AES256";

    public S3SourceConnectorConfig(Map<String, String> props) {
        this(S3SourceConnectorConfig.config(), props);
    }

    protected S3SourceConnectorConfig(ConfigDef configDef, Map<String, String> props) {
        super(configDef, props);
    }

    public Long getPollInterval() {
        return this.getLong(S3_POLL_INTERVAL_MS_CONFIG);
    }

    public boolean isBucketScanParallelEnabled() {
        return this.getBoolean("bucket.scan.parallel.enabled");
    }

    public static ConfigDef config() {
        boolean orderInGroup = false;
        ConfigDef configDef = StorageSourceConnectorConfig.config();
        int pollOrderInGroup =
            ((ConfigDef.ConfigKey) configDef.configKeys().get((Object) "poll.interval.ms"))
                .orderInGroup;
        configDef.configKeys().remove("poll.interval.ms");
        configDef.define(
            S3_POLL_INTERVAL_MS_CONFIG,
            ConfigDef.Type.LONG,
            (Object) POLL_INTERVAL_MS_DEFAULT,
            (ConfigDef.Validator) ConfigDef.Range.between((Number) 0, (Number) Long.MAX_VALUE),
            ConfigDef.Importance.LOW,
            "Frequency in milliseconds to poll for new or removed folders. This may result in"
                + " updated task configurations starting to poll for data in added folders or"
                + " stopping polling for data in removed folders.",
            "Connector",
            pollOrderInGroup,
            ConfigDef.Width.LONG,
            "Metadata Change Monitoring Interval (ms)");
        int formatOrderInGroup =
            ((ConfigDef.ConfigKey) configDef.configKeys().get((Object) "format.class"))
                .orderInGroup;
        configDef.configKeys().remove("format.class");
        configDef.define(
            "format.class",
            ConfigDef.Type.CLASS,
            ConfigDef.NO_DEFAULT_VALUE,
            (ConfigDef.Validator) Validators.instanceOf(StorageObjectFormat.class),
            ConfigDef.Importance.HIGH,
            "Class responsible for converting storage objects to source records.",
            "Connector",
            formatOrderInGroup,
            ConfigDef.Width.LONG,
            "Format class",
            Recommenders.anyOf(FORMAT_CLASS_VALID_VALUES));
        S3SourceConnectorConfig.addS3Configs(configDef);
        S3SourceConnectorConfig.addProxyConfigs(configDef);
        S3SourceConnectorConfig.registerFileMetadataHeadersConfig((ConfigDef) configDef);
        return configDef;
    }

    public boolean fileMetadataHeadersEnabled() {
        return this.getBoolean("file.metadata.headers.enable");
    }

    public boolean fileCreationTimeHeaderSupported() {
        return false;
    }

    private static void addS3Configs(ConfigDef config) {
        int orderInGroup = 0;
        Object[] serverEncryptionValues =
            new String[]{AES256_ENCRYPTION_MODE, KMS_ENCRYPTION_MODE};
        config.define(
            S3_BUCKET_CONFIG,
            ConfigDef.Type.STRING,
            S3_BUCKET_DEFAULT,
            (ConfigDef.Validator) Validators.nonEmptyString(),
            ConfigDef.Importance.HIGH,
            S3_BUCKET_DOC,
            S3_GROUP,
            ++orderInGroup,
            ConfigDef.Width.LONG,
            S3_BUCKET_DISPLAY)
              .define(
                  REGION_CONFIG,
                  ConfigDef.Type.STRING,
                  (Object) REGION_DEFAULT,
                  (ConfigDef.Validator)
                      Validators.oneStringOf(
                          (Iterable)
                              Region.regions().stream()
                                    .map(Region::toString)
                                    .collect(Collectors.toList()),
                          (boolean) false),
                  ConfigDef.Importance.MEDIUM,
                  REGION_DOC,
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  REGION_DISPLAY,
                  Recommenders.anyOf(
                      (Iterable)
                          Region.regions().stream()
                                .map(Region::toString)
                                .collect(Collectors.toList())))
              .define(
                  CREDENTIALS_PROVIDER_CLASS_CONFIG,
                  ConfigDef.Type.CLASS,
                  CREDENTIALS_PROVIDER_CLASS_DEFAULT,
                  (ConfigDef.Validator) Validators.instanceOf(AwsCredentialsProvider.class),
                  ConfigDef.Importance.LOW,
                  CREDENTIALS_PROVIDER_CLASS_DOC,
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  CREDENTIALS_PROVIDER_CLASS_DISPLAY)
              .define(
                  AWS_ACCESS_KEY_ID_CONFIG,
                  ConfigDef.Type.STRING,
                  (Object) "",
                  ConfigDef.Importance.MEDIUM,
                  AWS_ACCESS_KEY_ID_DOC,
                  S3_GROUP,
                  orderInGroup++,
                  ConfigDef.Width.LONG,
                  AWS_ACCESS_KEY_ID_DISPLAY)
              .define(
                  AWS_SECRET_ACCESS_KEY_CONFIG,
                  ConfigDef.Type.PASSWORD,
                  (Object) AWS_SECRET_ACCESS_KEY_DEFAULT,
                  ConfigDef.Importance.MEDIUM,
                  AWS_SECRET_ACCESS_KEY_DOC,
                  S3_GROUP,
                  orderInGroup++,
                  ConfigDef.Width.LONG,
                  AWS_SECRET_ACCESS_KEY_DISPLAY)
              .define(
                  S3_PART_RETRIES_CONFIG,
                  ConfigDef.Type.INT,
                  (Object) 3,
                  (ConfigDef.Validator)
                      Validators.between((Number) 0, (Number) Integer.MAX_VALUE),
                  ConfigDef.Importance.MEDIUM,
                  S3_PART_RETRIES_DOC,
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  S3_PART__RETRIES_DISPLAY)
              .define(
                  S3_RETRY_BACKOFF_CONFIG,
                  ConfigDef.Type.INT,
                  (Object) 200,
                  (ConfigDef.Validator)
                      Validators.between(
                          (Number) 0, (Number) S3_RETRY_MAX_BACKOFF_TIME_MS),
                  ConfigDef.Importance.LOW,
                  S3_RETRY_BACKOFF_DOC,
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.SHORT,
                  S3_RETRY_BACKOFF_MS_DISPLAY)
              .define(
                  WAN_MODE_CONFIG,
                  ConfigDef.Type.BOOLEAN,
                  (Object) false,
                  ConfigDef.Importance.MEDIUM,
                  WAN_MODE_DOC,
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  WAN_MODE_DISPLAY)
              .define(
                  PATH_STYLE_ACCESS_CONFIG,
                  ConfigDef.Type.BOOLEAN,
                  (Object) true,
                  ConfigDef.Importance.MEDIUM,
                  PATH_STYLE_ACCESS_DOC,
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  PATH_STYLE_DISPLAY)
              .define(
                  USE_HTTP_EXPECT_CONTINUE_CONFIG,
                  ConfigDef.Type.BOOLEAN,
                  (Object) true,
                  ConfigDef.Importance.LOW,
                  USE_HTTP_EXPECT_CONTINUE_DOC,
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.SHORT,
                  USE_HTTP_EXPECT_CONTINUE_DISPLAY)
              .define(
                  SSEA_CONFIG,
                  ConfigDef.Type.STRING,
                  (Object) "",
                  (ConfigDef.Validator)
                      Validators.anyOf(
                          (ConfigDef.Validator[])
                              new ConfigDef.Validator[]{
                                  Validators.oneOfAnyCase(
                                      (String[]) serverEncryptionValues),
                                  Validators.nullOrBlank()
                              }),
                  ConfigDef.Importance.LOW,
                  SSEA_DOC,
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  SSEA_DISPLAY,
                  Recommenders.anyOf((Object[]) serverEncryptionValues))
              .define(
                  SSE_CUSTOMER_KEY_CONFIG,
                  ConfigDef.Type.PASSWORD,
                  (Object) SSE_CUSTOMER_KEY_DEFAULT,
                  ConfigDef.Importance.LOW,
                  SSE_CUSTOMER_KEY_DOC,
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  SSE_CUSTOMER_KEY_DISPLAY)
              .define(
                  "bucket.scan.parallel.enabled",
                  ConfigDef.Type.BOOLEAN,
                  (Object) true,
                  ConfigDef.Importance.LOW,
                  "Enable parallel bucket scanning. When true, scans top-level folders"
                      + " concurrently using a thread pool with"
                      + " ``bucket.scan.executor.threads`` threads. When false, uses"
                      + " sequential scanning with a single thread scanning all of the files"
                      + " in the bucket.",
                  S3_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  "Bucket scan parallel enabled");
    }

    private static void addProxyConfigs(ConfigDef config) {
        int orderInGroup = 0;
        config.define(
            S3_PROXY_URL_CONFIG,
            ConfigDef.Type.STRING,
            (Object) "",
            (ConfigDef.Validator)
                Validators.anyOf(
                    (ConfigDef.Validator[])
                        new ConfigDef.Validator[]{
                            Validators.nullOrBlank(),
                            Validators.validUri(
                                (String[])
                                    new String[]{"http", "https"})
                        }),
            ConfigDef.Importance.LOW,
            S3_PROXY_URL_DOC,
            PROXY_GROUP,
            ++orderInGroup,
            ConfigDef.Width.LONG,
            S3_PROXY_URL_DISPLAY)
              .define(
                  S3_PROXY_USER_CONFIG,
                  ConfigDef.Type.STRING,
                  (Object) S3_PROXY_USER_DEFAULT,
                  ConfigDef.Importance.LOW,
                  S3_PROXY_USER_DOC,
                  PROXY_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  S3_PROXY_USER_DISPLAY)
              .define(
                  S3_PROXY_PASS_CONFIG,
                  ConfigDef.Type.PASSWORD,
                  (Object) S3_PROXY_PASS_DEFAULT,
                  ConfigDef.Importance.LOW,
                  S3_PROXY_PASS_DOC,
                  PROXY_GROUP,
                  ++orderInGroup,
                  ConfigDef.Width.LONG,
                  S3_PROXY_PASS_DISPLAY);
    }

    public boolean isProxyAuthConfigured() {
        return this.isProxyUserConfigured() && this.isProxyPasswordConfigured();
    }

    private boolean isProxyUserConfigured() {
        return !StringUtils.isBlank((CharSequence) this.proxyUser());
    }

    private boolean isProxyPasswordConfigured() {
        return this.proxyPassword() != null
            && !StringUtils.isBlank((CharSequence) this.proxyPassword().value());
    }

    public boolean shouldUseAwsCreds() {
        return StringUtils.isNotBlank((CharSequence) this.awsAccessKeyId())
            && StringUtils.isNotBlank((CharSequence) this.awsSecretAccessKey());
    }

    public String bucketName() {
        return this.getString(S3_BUCKET_CONFIG);
    }

    public AwsCredentialsProvider credentialsProvider() {
        try {
            Class providerClass = this.getClass(CREDENTIALS_PROVIDER_CLASS_CONFIG);
            Method method = providerClass.getMethod("create", new Class[0]);
            AwsCredentialsProvider provider =
                (AwsCredentialsProvider) method.invoke(null, new Object[0]);
            if (provider instanceof Configurable) {
                log.info("Configuring the input provider with the configs");
                Map configs = this.originalsWithPrefix(CREDENTIALS_PROVIDER_CONFIG_PREFIX);
                configs.remove(
                    CREDENTIALS_PROVIDER_CLASS_CONFIG.substring(
                        CREDENTIALS_PROVIDER_CONFIG_PREFIX.length()));
                ((Configurable) provider).configure(configs);
            } else if (this.shouldUseAwsCreds()) {
                log.info(
                    "Using configured AWS access key credentials instead of configured"
                        + " credentials provider class.");
                AwsBasicCredentials basicCredentials =
                    AwsBasicCredentials.create(
                        (String) this.awsAccessKeyId(), (String) this.awsSecretAccessKey());
                return StaticCredentialsProvider.create((AwsCredentials) basicCredentials);
            }
            log.info(
                "No AWS credentials were passed in via connector config. Using configured"
                    + " credentials provider class.");
            return provider;
        } catch (IllegalAccessException | NoSuchMethodException | InvocationTargetException e) {
            throw new ConnectException(
                "Invalid class for: s3.credentials.provider.class", (Throwable) e);
        }
    }

    public String awsAccessKeyId() {
        return this.getString(AWS_ACCESS_KEY_ID_CONFIG);
    }

    public String awsSecretAccessKey() {
        return this.getPassword(AWS_SECRET_ACCESS_KEY_CONFIG).value();
    }

    public int partRetries() {
        return this.getInt(S3_PART_RETRIES_CONFIG);
    }

    public boolean pathStyleAccess() {
        return this.getBoolean(PATH_STYLE_ACCESS_CONFIG);
    }

    public String proxyUrl() {
        return this.getString(S3_PROXY_URL_CONFIG);
    }

    public String proxyUser() {
        return this.getString(S3_PROXY_USER_CONFIG);
    }

    public Password proxyPassword() {
        return this.getPassword(S3_PROXY_PASS_CONFIG);
    }

    public Region region() {
        return Region.of((String) this.getString(REGION_CONFIG).toLowerCase().replace("_", "-"));
    }

    public int retryBackoffMs() {
        return this.getInt(S3_RETRY_BACKOFF_CONFIG);
    }

    public ServerSideEncryption sseaAlgorithm() {
        if (!this.getString(SSEA_CONFIG).isEmpty()) {
            switch (this.getString(SSEA_CONFIG).toUpperCase()) {
                case "AES256":
                {
                    return ServerSideEncryption.AES256;
                }
                case "KMS":
                {
                    return ServerSideEncryption.AWS_KMS;
                }
            }
            log.warn(
                "Unknown server-side encryption algorithm: {}. No server-side encryption will"
                    + " be used.",
                (Object) this.getString(SSEA_CONFIG));
            return null;
        }
        return null;
    }

    public String sseCustomerKey() {
        return ServerSideEncryption.AES256 == this.sseaAlgorithm()
            && this.getPassword(SSE_CUSTOMER_KEY_CONFIG) != null
            ? this.getPassword(SSE_CUSTOMER_KEY_CONFIG).value()
            : null;
    }

    public boolean useExpectContinue() {
        return this.getBoolean(USE_HTTP_EXPECT_CONTINUE_CONFIG);
    }

    public boolean wanModeEnabled() {
        return this.getBoolean(WAN_MODE_CONFIG);
    }

    public static void main(String[] args) {
        System.out.println(S3SourceConnectorConfig.config().toEnrichedRst());
    }
}

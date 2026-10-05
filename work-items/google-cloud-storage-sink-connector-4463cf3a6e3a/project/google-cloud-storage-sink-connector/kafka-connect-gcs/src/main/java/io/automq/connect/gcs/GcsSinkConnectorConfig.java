package io.automq.connect.gcs;

import com.google.api.gax.core.CredentialsProvider;
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import io.automq.connect.ak.util.Utils;
import io.automq.connect.gcs.auth.DefaultSinkCredentialsProvider;
import io.automq.connect.gcs.format.avro.AvroFormat;
import io.automq.connect.gcs.format.bytearray.ByteArrayFormat;
import io.automq.connect.gcs.format.json.JsonFormat;
import io.automq.connect.gcs.format.parquet.ParquetFormat;
import io.automq.connect.gcs.storage.CompressionType;
import io.automq.connect.gcs.storage.GcsStorage;
import io.confluent.connect.storage.StorageSinkConnectorConfig;
import io.confluent.connect.storage.common.ComposableConfig;
import io.confluent.connect.storage.common.GenericRecommender;
import io.confluent.connect.storage.common.ParentValueRecommender;
import io.confluent.connect.storage.common.StorageCommonConfig;
import io.confluent.connect.storage.common.util.StringUtils;
import io.confluent.connect.storage.partitioner.DailyPartitioner;
import io.confluent.connect.storage.partitioner.DefaultPartitioner;
import io.confluent.connect.storage.partitioner.FieldPartitioner;
import io.confluent.connect.storage.partitioner.HourlyPartitioner;
import io.confluent.connect.storage.partitioner.PartitionerConfig;
import io.confluent.connect.storage.partitioner.TimeBasedPartitioner;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.common.Configurable;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GcsSinkConnectorConfig extends StorageSinkConnectorConfig {
    private static final Logger log = LoggerFactory.getLogger(GcsSinkConnectorConfig.class);
    public static final String GCS_BUCKET_CONFIG = "gcs.bucket.name";
    public static final String PART_SIZE_CONFIG = "gcs.part.size";
    public static final int PART_SIZE_DEFAULT = 0x1900000;
    public static final String GCS_PART_RETRIES_CONFIG = "gcs.part.retries";
    public static final int GCS_PART_RETRIES_DEFAULT = 3;
    public static final long GCS_RETRY_MAX_BACKOFF_TIME_MS = TimeUnit.HOURS.toMillis(24L);
    public static final String GCS_RETRY_BACKOFF_CONFIG = "gcs.retry.backoff.ms";
    public static final int GCS_RETRY_BACKOFF_DEFAULT = 200;
    public static final String GOOGLE_APPLICATION_CREDENTIALS = "GOOGLE_APPLICATION_CREDENTIALS";
    public static final String COMPRESSION_TYPE_CONFIG = "gcs.compression.type";
    public static final String COMPRESSION_TYPE_DEFAULT = "none";
    public static final String GCS_PARTS_PREFIX = "gcs.parts.prefix";
    public static final String GCS_PARTS_PREFIX_DOC = "DEPRECATED. Multipart uploads no longer use a part prefix.";
    public static final String GCS_PARTS_PREFIX_DEFAULT = "parts";
    public static final String FORMAT_BYTEARRAY_EXTENSION_CONFIG = "format.bytearray.extension";
    public static final String FORMAT_BYTEARRAY_EXTENSION_DEFAULT = ".bin";
    public static final String FORMAT_BYTEARRAY_LINE_SEPARATOR_CONFIG = "format.bytearray.separator";
    public static final String FORMAT_BYTEARRAY_LINE_SEPARATOR_DEFAULT = System.lineSeparator();
    public static final String CREDENTIALS_PROVIDER_CLASS_CONFIG = "gcs.credentials.provider.class";
    public static final Class<? extends CredentialsProvider> CREDENTIALS_PROVIDER_CLASS_DEFAULT =
            DefaultSinkCredentialsProvider.class;
    public static final String CREDENTIALS_PROVIDER_CONFIG_PREFIX = "gcs.credentials.provider.";
    public static final String CREDENTIALS_PROVIDER_CLASS_CONFIG_DOC =
            "Credential provider or provider chain to use for authentication to Google. This is a java class that "
                    + "implements the `com.google.api.gax.core.CredentialsProvider` interface. By default this uses "
                    + "an internal implementation that uses the credentials specified in the `gcs.credentials.path` "
                    + "or `gcs.credentials.json` configuration. Users may provide their custom implementation by "
                    + "specifying the fully qualified class name here and ensuring that the jar is available in the "
                    + "`plugin.path` or `classpath`. Any connector configuration prefixed by "
                    + "`gcs.credentials.provider.` will be passed to the custom provider if it also implements the "
                    + "`org.apache.kafka.common.Configurable` interface, after removing the prefix.";
    public static final String CREDENTIALS_PATH_CONFIG = "gcs.credentials.path";
    public static final String CREDENTIALS_PATH_DEFAULT = "";
    public static final String CREDENTIALS_JSON_VALUE_CONFIG = "gcs.credentials.json";
    public static final String CREDENTIALS_JSON_VALUE_DEFAULT = null;
    public static final String CREDENTIALS_JSON_VALUE_DOC =
            "The contents of the JSON service key file. If empty, credentials are read from the "
                    + "``gcs.credentials.path`` configuration.";
    public static final String CREDENTIALS_JSON_VALUE_DISPLAY = "JSON Credentials";
    private static final String GOOGLE_API_URL = "https://www.googleapis.com/auth/cloud-platform";
    public static final String BEHAVIOR_ON_NULL_VALUES_CONFIG = "behavior.on.null.values";
    public static final String BEHAVIOR_ON_NULL_VALUES_DEFAULT = BehaviorOnNullValues.FAIL.toString();
    public static final String MAX_WRITE_DURATION = "max.write.duration.ms";
    public static final long MAX_WRITE_DURATION_DEFAULT = Long.MAX_VALUE;
    public static final String MAX_WRITE_DURATION_DOC =
            "The maximum duration that a task will spend in batching and writing to GCS. If the write operation "
                    + "takes longer than this the task will voluntarily return from the put method. This prevents "
                    + "the consumer from being revoked from the group. It also mitigates (but does not eliminate) "
                    + "the risk of a zombie task to continue writing to GCS after it has been revoked.";
    public static final String ENABLE_CONDITIONAL_WRITES_CONFIG = "enable.conditional.writes";
    private static final boolean ENABLE_CONDITIONAL_WRITES_DEFAULT = true;
    private static final String ENABLE_CONDITIONAL_WRITES_DOC =
            "Flag to control whether to enable conditional writes during multipart upload. The config will be "
                    + "ignored if scheduled rotation is disabled by setting `rotate.schedule.interval.ms` to -1 or "
                    + "the connector is configured to write kafka keys or headers to GCS";
    private static final String ENABLE_CONDITIONAL_WRITES_DISPLAY =
            "Enable conditional writes during multipart upload";
    public static final String MAX_FILE_SCAN_LIMIT_CONFIG = "max.files.scan.limit";
    private static final String MAX_FILE_SCAN_LIMIT_DEFAULT = "100";
    public static final String PARTITIONER_MAX_OPEN_FILES_CONFIG = "partitioner.max.open.files";
    private static final int PARTITIONER_MAX_OPEN_FILES_DEFAULT = -1;
    private final String name;
    private final StorageCommonConfig commonConfig;
    private final PartitionerConfig partitionerConfig;
    private final Map<String, ComposableConfig> propertyToConfig = new HashMap<String, ComposableConfig>();
    private final Set<AbstractConfig> allConfigs = new HashSet<AbstractConfig>();
    private static final GenericRecommender STORAGE_CLASS_RECOMMENDER = new GenericRecommender();
    private static final GenericRecommender FORMAT_CLASS_RECOMMENDER = new GenericRecommender();
    private static final GenericRecommender PARTITIONER_CLASS_RECOMMENDER = new GenericRecommender();
    private static final ParentValueRecommender AVRO_COMPRESSION_RECOMMENDER = new ParentValueRecommender(
            "format.class",
            AvroFormat.class,
            (Object[])AVRO_SUPPORTED_CODECS
    );
    private static final ParquetCodecRecommender PARQUET_COMPRESSION_RECOMMENDER = new ParquetCodecRecommender();

    public static ConfigDef newConfigDef() {
        ConfigDef configDef = StorageSinkConnectorConfig.newConfigDef(
                (ConfigDef.Recommender)FORMAT_CLASS_RECOMMENDER,
                (ConfigDef.Recommender)AVRO_COMPRESSION_RECOMMENDER
        );
        String connectorGroup = "Connector";
        int latestOrderInGroup = configDef.configKeys()
                .values()
                .stream()
                .filter(c -> "Connector".equalsIgnoreCase(c.group))
                .map(c -> c.orderInGroup)
                .max(Integer::compare)
                .orElse(0);
        StorageSinkConnectorConfig.enableParquetConfig(
                configDef,
                PARQUET_COMPRESSION_RECOMMENDER,
                "Connector",
                latestOrderInGroup
        );
        String group = "GCS";
        int orderInGroup = 0;
        configDef.define(
                GCS_BUCKET_CONFIG,
                ConfigDef.Type.STRING,
                ConfigDef.Importance.HIGH,
                "The GCS Bucket.",
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                "GCS Bucket"
        );
        configDef.define(
                PART_SIZE_CONFIG,
                ConfigDef.Type.INT,
                (Object)0x1900000,
                (ConfigDef.Validator)new PartRange(),
                ConfigDef.Importance.HIGH,
                "The Part Size in GCS Multi-part Uploads.",
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                "GCS Part Size"
        );
        configDef.define(
                GCS_PART_RETRIES_CONFIG,
                ConfigDef.Type.INT,
                (Object)3,
                (ConfigDef.Validator)ConfigDef.Range.atLeast((Number)0L),
                ConfigDef.Importance.MEDIUM,
                "Number of upload retries of a single GCS part. Zero means no retries.",
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                "GCS Part Upload Retries"
        );
        configDef.define(
                GCS_PARTS_PREFIX,
                ConfigDef.Type.STRING,
                (Object)GCS_PARTS_PREFIX_DEFAULT,
                (ConfigDef.Validator)new ConfigDef.NonEmptyString(),
                ConfigDef.Importance.LOW,
                GCS_PARTS_PREFIX_DOC,
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                "GCS Parts Prefix for temporary objects in multipart uploads."
        );
        configDef.define(
                GCS_RETRY_BACKOFF_CONFIG,
                ConfigDef.Type.LONG,
                (Object)200,
                (ConfigDef.Validator)ConfigDef.Range.atLeast((Number)0L),
                ConfigDef.Importance.LOW,
                "How long to wait in milliseconds before attempting the first retry of a failed GCS request. "
                        + "Upon a failure, this connector may wait up to twice as long as the previous wait, up to "
                        + "the maximum number of retries. This avoids retrying in a tight loop under failure "
                        + "scenarios.",
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.SHORT,
                "Retry Backoff (ms)"
        );
        configDef.define(
                FORMAT_BYTEARRAY_EXTENSION_CONFIG,
                ConfigDef.Type.STRING,
                (Object)FORMAT_BYTEARRAY_EXTENSION_DEFAULT,
                ConfigDef.Importance.LOW,
                String.format(
                        "Output file extension for ByteArrayFormat. Defaults to '%s'",
                        FORMAT_BYTEARRAY_EXTENSION_DEFAULT
                ),
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                "Output file extension for ByteArrayFormat"
        );
        configDef.define(
                FORMAT_BYTEARRAY_LINE_SEPARATOR_CONFIG,
                ConfigDef.Type.STRING,
                null,
                ConfigDef.Importance.LOW,
                "String inserted between records for ByteArrayFormat. Defaults to 'System.lineSeparator()' and may "
                        + "contain escape sequences like '\\n'. An input record that contains the line separator will "
                        + "look like multiple records in the output GCS object.",
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                "Line separator ByteArrayFormat"
        );
        configDef.define(
                CREDENTIALS_PATH_CONFIG,
                ConfigDef.Type.STRING,
                (Object)CREDENTIALS_PATH_DEFAULT,
                ConfigDef.Importance.LOW,
                "Path to credentials file. If empty, credentials are read from theGOOGLE_APPLICATION_CREDENTIALS "
                        + "environment variable.",
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                "GCS Credentials Path"
        );
        configDef.define(
                CREDENTIALS_JSON_VALUE_CONFIG,
                ConfigDef.Type.PASSWORD,
                (Object)CREDENTIALS_JSON_VALUE_DEFAULT,
                ConfigDef.Importance.HIGH,
                CREDENTIALS_JSON_VALUE_DOC,
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                CREDENTIALS_JSON_VALUE_DISPLAY
        );
        configDef.define(
                CREDENTIALS_PROVIDER_CLASS_CONFIG,
                ConfigDef.Type.CLASS,
                CREDENTIALS_PROVIDER_CLASS_DEFAULT,
                (ConfigDef.Validator)new CredentialProviderValidator(),
                ConfigDef.Importance.LOW,
                CREDENTIALS_PROVIDER_CLASS_CONFIG_DOC,
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                "Google Credentials Provider Class"
        );
        configDef.define(
                COMPRESSION_TYPE_CONFIG,
                ConfigDef.Type.STRING,
                (Object)COMPRESSION_TYPE_DEFAULT,
                (ConfigDef.Validator)new CompressionTypeValidator(),
                ConfigDef.Importance.LOW,
                "Compression type for file written to GCS. Applied when using JsonFormat or ByteArrayFormat. "
                        + "Available values: none, gzip.",
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                "Compression type"
        );
        configDef.define(
                BEHAVIOR_ON_NULL_VALUES_CONFIG,
                ConfigDef.Type.STRING,
                (Object)BEHAVIOR_ON_NULL_VALUES_DEFAULT,
                BehaviorOnNullValues.VALIDATOR,
                ConfigDef.Importance.LOW,
                "How to handle records with a null value (i.e. Kafka tombstone records). Valid options are 'ignore' "
                        + "and 'fail'.",
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.SHORT,
                "Behavior for null-valued records"
        );
        configDef.define(
                MAX_WRITE_DURATION,
                ConfigDef.Type.LONG,
                (Object)Long.MAX_VALUE,
                ConfigDef.Importance.LOW,
                MAX_WRITE_DURATION_DOC,
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.SHORT,
                "Maximum write duration"
        );
        configDef.define(
                ENABLE_CONDITIONAL_WRITES_CONFIG,
                ConfigDef.Type.BOOLEAN,
                (Object)true,
                ConfigDef.Importance.LOW,
                ENABLE_CONDITIONAL_WRITES_DOC,
                "GCS",
                ++orderInGroup,
                ConfigDef.Width.SHORT,
                ENABLE_CONDITIONAL_WRITES_DISPLAY
        );
        configDef.defineInternal(
                MAX_FILE_SCAN_LIMIT_CONFIG,
                ConfigDef.Type.INT,
                (Object)MAX_FILE_SCAN_LIMIT_DEFAULT,
                ConfigDef.Importance.LOW
        );
        configDef.defineInternal(
                PARTITIONER_MAX_OPEN_FILES_CONFIG,
                ConfigDef.Type.INT,
                PARTITIONER_MAX_OPEN_FILES_DEFAULT,
                ConfigDef.Importance.LOW
        );
        return configDef;
    }

    public GcsSinkConnectorConfig(Map<String, String> props) {
        this(GcsSinkConnectorConfig.newConfigDef(), props);
    }

    protected GcsSinkConnectorConfig(ConfigDef configDef, Map<String, String> props) {
        super(configDef, props);
        ConfigDef storageCommonConfigDef = StorageCommonConfig.newConfigDef(
                (ConfigDef.Recommender)STORAGE_CLASS_RECOMMENDER
        );
        this.commonConfig = new StorageCommonConfig(storageCommonConfigDef, this.originalsStrings());
        ConfigDef partitionerConfigDef = PartitionerConfig.newConfigDef(
                (ConfigDef.Recommender)PARTITIONER_CLASS_RECOMMENDER
        );
        this.partitionerConfig = new PartitionerConfig(partitionerConfigDef, this.originalsStrings());
        this.name = GcsSinkConnectorConfig.parseName(this.originalsStrings());
        this.addToGlobal((AbstractConfig)this.partitionerConfig);
        this.addToGlobal((AbstractConfig)this.commonConfig);
        this.addToGlobal((AbstractConfig)this);
        if (StringUtils.isBlank((String)this.credentialsPath())
                && StringUtils.isBlank((String)System.getenv(GOOGLE_APPLICATION_CREDENTIALS))
                && StringUtils.isBlank((String)this.credentialsJsonContent())
                && this.getClass(CREDENTIALS_PROVIDER_CLASS_CONFIG).equals(DefaultSinkCredentialsProvider.class)) {
            throw new ConfigException("No credentials or credential provider specified.");
        }
        this.validateTimezone();
    }

    private void validateTimezone() {
        String timezone = this.getString("timezone");
        long rotateScheduleIntervalMs = this.getLong("rotate.schedule.interval.ms");
        if (rotateScheduleIntervalMs > 0L && timezone.isEmpty()) {
            throw new ConfigException(String.format(
                    "%s configuration must be set when using %s",
                    "timezone",
                    "rotate.schedule.interval.ms"
            ));
        }
    }

    private void addToGlobal(AbstractConfig config) {
        this.allConfigs.add(config);
        this.addConfig(config.values(), (ComposableConfig)config);
    }

    private void addConfig(Map<String, ?> parsedProps, ComposableConfig config) {
        for (String key : parsedProps.keySet()) {
            this.propertyToConfig.put(key, config);
        }
    }

    public String getBucketName() {
        return this.getString(GCS_BUCKET_CONFIG);
    }

    public int getPartSize() {
        return this.getInt(PART_SIZE_CONFIG);
    }

    public String getByteArrayExtension() {
        return this.getString(FORMAT_BYTEARRAY_EXTENSION_CONFIG);
    }

    public String credentialsPath() {
        return this.getString(CREDENTIALS_PATH_CONFIG);
    }

    private Password credentialsJsonValue() {
        return this.getPassword(CREDENTIALS_JSON_VALUE_CONFIG);
    }

    public String credentialsJsonContent() {
        Password jsonValue = this.credentialsJsonValue();
        return jsonValue == null ? null : jsonValue.value();
    }

    public Class<?> formatClass() {
        return this.getClass("format.class");
    }

    public String getFormatByteArrayLineSeparator() {
        if (this.originalsStrings().containsKey(FORMAT_BYTEARRAY_LINE_SEPARATOR_CONFIG)) {
            return (String)this.originalsStrings().get(FORMAT_BYTEARRAY_LINE_SEPARATOR_CONFIG);
        }
        return FORMAT_BYTEARRAY_LINE_SEPARATOR_DEFAULT;
    }

    protected static String parseName(Map<String, String> props) {
        return props.getOrDefault("name", "GCS-sink");
    }

    public String getName() {
        return this.name;
    }

    public CompressionType getCompressionType() {
        return CompressionType.forName(this.getString(COMPRESSION_TYPE_CONFIG));
    }

    public Object get(String key) {
        ComposableConfig config = this.propertyToConfig.get(key);
        if (config == null) {
            throw new ConfigException(String.format("Unknown configuration '%s'", key));
        }
        return config == this ? super.get(key) : config.get(key);
    }

    public Map<String, ?> plainValues() {
        HashMap map = new HashMap();
        for (AbstractConfig config : this.allConfigs) {
            map.putAll(config.values());
        }
        return map;
    }

    public static ConfigDef getConfig() {
        HashSet<String> skip = new HashSet<String>();
        skip.add("shutdown.timeout.ms");
        ConfigDef visible = new ConfigDef();
        GcsSinkConnectorConfig.addAllConfigKeys(visible, GcsSinkConnectorConfig.newConfigDef(), skip);
        GcsSinkConnectorConfig.addAllConfigKeys(
                visible,
                StorageCommonConfig.newConfigDef((ConfigDef.Recommender)STORAGE_CLASS_RECOMMENDER),
                skip
        );
        GcsSinkConnectorConfig.addAllConfigKeys(
                visible,
                PartitionerConfig.newConfigDef((ConfigDef.Recommender)PARTITIONER_CLASS_RECOMMENDER),
                skip
        );
        return visible;
    }

    private static void addAllConfigKeys(ConfigDef container, ConfigDef other, Set<String> skip) {
        for (ConfigDef.ConfigKey key : other.configKeys().values()) {
            if (skip == null || skip.contains(key.name)) continue;
            container.define(key);
        }
    }

    public Credentials getCredentials() {
        try {
            CredentialProviderValidator.validateCredentialsProviderClass(
                    this.getClass(CREDENTIALS_PROVIDER_CLASS_CONFIG)
            );
            Object provider = this.getCredentialsProvider();
            if (provider instanceof Configurable) {
                log.info("Configuring provider {}", (Object)provider.getClass().getName());
                Map configs = this.originalsWithPrefix(CREDENTIALS_PROVIDER_CONFIG_PREFIX);
                configs.remove("class");
                if (provider instanceof DefaultSinkCredentialsProvider) {
                    if (this.getPassword(CREDENTIALS_JSON_VALUE_CONFIG) != null) {
                        configs.put("credentials.json", this.getPassword(CREDENTIALS_JSON_VALUE_CONFIG).value());
                    }
                    if (StringUtils.isNotBlank((String)this.getString(CREDENTIALS_PATH_CONFIG))) {
                        configs.put("credentials.path", this.getString(CREDENTIALS_PATH_CONFIG));
                    }
                }
                ((Configurable)provider).configure(configs);
            }
            if (provider instanceof GoogleCredentials) {
                return (GoogleCredentials)provider;
            }
            if (provider instanceof CredentialsProvider) {
                return ((CredentialsProvider)provider).getCredentials();
            }
            throw new ConnectException("Unsupported credentials class type: " + provider.getClass().getName());
        }
        catch (ConfigException | ConnectException e) {
            throw e;
        }
        catch (Exception e) {
            throw new ConnectException(
                    "Error obtaining credentials from custom credential provider ",
                    (Throwable)e
            );
        }
    }

    Object getCredentialsProvider() {
        try {
            CredentialProviderValidator.validateCredentialsProviderClass(
                    this.getClass(CREDENTIALS_PROVIDER_CLASS_CONFIG)
            );
            return this.getClass(CREDENTIALS_PROVIDER_CLASS_CONFIG)
                    .getConstructor(new Class[0])
                    .newInstance(new Object[0]);
        }
        catch (IllegalAccessException
                | InstantiationException
                | NoSuchMethodException
                | InvocationTargetException e) {
            ConfigException configException = new ConfigException(
                    CREDENTIALS_PROVIDER_CLASS_CONFIG,
                    this.getClass(CREDENTIALS_PROVIDER_CLASS_CONFIG).getName(),
                    "Unable to instantiate credentials provider"
            );
            configException.initCause(e);
            throw configException;
        }
    }

    public CompressionCodecName parquetCompressionCodecName() {
        return this.getString("parquet.codec").equalsIgnoreCase(COMPRESSION_TYPE_DEFAULT)
                ? CompressionCodecName.fromConf(null)
                : CompressionCodecName.fromConf((String)this.getString("parquet.codec"));
    }

    public BehaviorOnNullValues nullValueBehavior() {
        return BehaviorOnNullValues.valueOf(this.getString(BEHAVIOR_ON_NULL_VALUES_CONFIG).toUpperCase());
    }

    public boolean shouldEnableConditionalWrites() {
        return this.getBoolean(ENABLE_CONDITIONAL_WRITES_CONFIG) != false
                && this.getLong("rotate.schedule.interval.ms") != -1L;
    }

    public static void main(String[] args) {
        System.out.println(GcsSinkConnectorConfig.getConfig().toEnrichedRst());
    }

    static {
        STORAGE_CLASS_RECOMMENDER.addValidValues(Arrays.asList(GcsStorage.class));
        FORMAT_CLASS_RECOMMENDER.addValidValues(Arrays.asList(
                AvroFormat.class,
                ByteArrayFormat.class,
                JsonFormat.class,
                ParquetFormat.class
        ));
        PARTITIONER_CLASS_RECOMMENDER.addValidValues(Arrays.asList(
                DefaultPartitioner.class,
                HourlyPartitioner.class,
                DailyPartitioner.class,
                TimeBasedPartitioner.class,
                FieldPartitioner.class
        ));
    }

    private static class ParquetCodecRecommender extends ParentValueRecommender implements ConfigDef.Validator {
        public static final Map<String, CompressionCodecName> TYPES_BY_NAME = Arrays.stream(
                CompressionCodecName.values()
        )
                .filter(c -> !c.equals((Object)CompressionCodecName.UNCOMPRESSED))
                .collect(Collectors.toMap(c -> c.name().toLowerCase(), Function.identity()));
        public static final List<String> ALLOWED_VALUES;

        public ParquetCodecRecommender() {
            super("format.class", ParquetFormat.class, ALLOWED_VALUES.toArray());
        }

        public void ensureValid(String name, Object compressionCodecName) {
            String compressionCodecNameString = ((String)compressionCodecName).trim().toLowerCase();
            if (!TYPES_BY_NAME.containsKey(compressionCodecNameString)) {
                throw new ConfigException(name, compressionCodecName, "Value must be one of: " + ALLOWED_VALUES);
            }
        }

        public String toString() {
            return "[" + Utils.join(ALLOWED_VALUES, (String)", ") + "]";
        }

        static {
            TYPES_BY_NAME.put(
                    GcsSinkConnectorConfig.COMPRESSION_TYPE_DEFAULT,
                    CompressionCodecName.UNCOMPRESSED
            );
            ALLOWED_VALUES = new ArrayList<String>(TYPES_BY_NAME.keySet());
            Collections.reverse(ALLOWED_VALUES);
        }
    }

    public static enum BehaviorOnNullValues {
        IGNORE,
        FAIL;

        public static final ConfigDef.Validator VALIDATOR;

        public static String[] names() {
            BehaviorOnNullValues[] behaviors = BehaviorOnNullValues.values();
            String[] result = new String[behaviors.length];
            for (int i = 0; i < behaviors.length; ++i) {
                result[i] = behaviors[i].toString();
            }
            return result;
        }

        public String toString() {
            return this.name().toLowerCase(Locale.ROOT);
        }

        static {
            VALIDATOR = new ConfigDef.Validator(){
                private final ConfigDef.ValidString validator = ConfigDef.ValidString.in(
                        (String[])BehaviorOnNullValues.names()
                );

                public void ensureValid(String name, Object value) {
                    if (value instanceof String) {
                        value = ((String)value).toLowerCase(Locale.ROOT);
                    }
                    this.validator.ensureValid(name, value);
                }

                public String toString() {
                    return this.validator.toString();
                }
            };
        }
    }

    private static class CredentialProviderValidator implements ConfigDef.Validator {
        private CredentialProviderValidator() {
        }

        private static void validateCredentialsProviderClass(Object providerClass) {
            if (providerClass == null) {
                return;
            }
            if (!CredentialsProvider.class.isAssignableFrom((Class)providerClass)
                    && !GoogleCredentials.class.isAssignableFrom((Class)providerClass)) {
                throw new ConfigException(
                        GcsSinkConnectorConfig.CREDENTIALS_PROVIDER_CLASS_CONFIG,
                        providerClass,
                        "Provided class must implement CredentialsProvider or extend GoogleCredentials"
                );
            }
            try {
                ((Class)providerClass).getConstructor(new Class[0]);
            }
            catch (NoSuchMethodException e) {
                throw new ConfigException(
                        GcsSinkConnectorConfig.CREDENTIALS_PROVIDER_CLASS_CONFIG,
                        providerClass,
                        "Provided class must have a no-arg constructor"
                );
            }
        }

        public void ensureValid(String s, Object o) {
            CredentialProviderValidator.validateCredentialsProviderClass(o);
        }
    }

    private static class CompressionTypeValidator implements ConfigDef.Validator {
        public static final Map<String, CompressionType> TYPES_BY_NAME = new HashMap<String, CompressionType>();
        public static final String ALLOWED_VALUES;

        private CompressionTypeValidator() {
        }

        public void ensureValid(String name, Object compressionType) {
            String compressionTypeString = ((String)compressionType).trim();
            if (!TYPES_BY_NAME.containsKey(compressionTypeString)) {
                throw new ConfigException(name, compressionType, "Value must be one of: " + ALLOWED_VALUES);
            }
        }

        public String toString() {
            return "[" + ALLOWED_VALUES + "]";
        }

        static {
            ArrayList<String> names = new ArrayList<String>();
            for (CompressionType compressionType : CompressionType.values()) {
                TYPES_BY_NAME.put(compressionType.name, compressionType);
                names.add(compressionType.name);
            }
            ALLOWED_VALUES = Utils.join(names, (String)", ");
        }
    }

    private static class PartRange implements ConfigDef.Validator {
        final int min = 0x500000;
        final int max = Integer.MAX_VALUE;

        private PartRange() {
        }

        public void ensureValid(String name, Object value) {
            if (value == null) {
                throw new ConfigException(name, value, "Part size must be non-null");
            }
            Number number = (Number)value;
            if (number.longValue() < 0x500000L) {
                throw new ConfigException(name, value, "Part size must be at least: 5242880 bytes (5MB)");
            }
            if (number.longValue() > Integer.MAX_VALUE) {
                throw new ConfigException(name, value, "Part size can be no greater than: 2147483647 bytes (~2GB)");
            }
        }

        public String toString() {
            return "[5242880,...,2147483647]";
        }
    }
}

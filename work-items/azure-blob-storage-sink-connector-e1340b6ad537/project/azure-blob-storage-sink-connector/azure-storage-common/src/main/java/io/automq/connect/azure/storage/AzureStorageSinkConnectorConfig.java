package io.automq.connect.azure.storage;

import io.automq.connect.azure.storage.format.avro.AvroFormat;
import io.automq.connect.azure.storage.format.bytearray.ByteArrayFormat;
import io.automq.connect.azure.storage.format.json.JsonFormat;
import io.automq.connect.azure.storage.format.parquet.ParquetFormat;
import io.confluent.connect.storage.Storage;
import io.confluent.connect.storage.StorageSinkConnectorConfig;
import io.confluent.connect.storage.common.ComposableConfig;
import io.confluent.connect.storage.common.ParentValueRecommender;
import io.automq.connect.util.StringUtils;
import io.confluent.connect.storage.format.Format;
import io.confluent.connect.storage.partitioner.DailyPartitioner;
import io.confluent.connect.storage.partitioner.DefaultPartitioner;
import io.confluent.connect.storage.partitioner.FieldPartitioner;
import io.confluent.connect.storage.partitioner.HourlyPartitioner;
import io.confluent.connect.storage.partitioner.Partitioner;
import io.confluent.connect.storage.partitioner.PartitionerConfig;
import io.confluent.connect.storage.partitioner.TimeBasedPartitioner;
import io.confluent.connect.storage.schema.StorageSchemaCompatibility;
import io.automq.connect.utils.Strings;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.validators.Validators;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.ConfigDef.ConfigKey;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Recommender;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.kafka.common.config.types.Password;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.joda.time.DateTimeZone;

public class AzureStorageSinkConnectorConfig extends StorageSinkConnectorConfig {
    public static final String FORMAT_BYTEARRAY_EXTENSION_CONFIG = "format.bytearray.extension";
    private static final String FORMAT_BYTEARRAY_EXTENSION_DOC =
        "Output file extension for when using the ByteArrayFormat.";
    private static final String FORMAT_BYTEARRAY_EXTENSION_DISPLAY = "ByteArrayFormat Output File Extension";
    private static final String FORMAT_BYTEARRAY_EXTENSION_DEFAULT = ".bin";
    public static final String FORMAT_BYTEARRAY_LINE_SEPARATOR_CONFIG = "format.bytearray.separator";
    private static final String FORMAT_BYTEARRAY_LINE_SEPARATOR_DOC =
        "String inserted between records in the same file for ByteArrayFormat. Defaults to ``System.lineSeparator()`` "
            + "and may contain escape sequences like ``\\n``. An input record that contains the line separator will "
            + "look like multiple records in the output Azure object.";
    private static final String FORMAT_BYTEARRAY_LINE_SEPARATOR_DISPLAY = "ByteArrayFormat Line Separator";
    private static final String FORMAT_BYTEARRAY_LINE_SEPARATOR_DEFAULT = null;
    public static final String COMPRESSION_TYPE_CONFIG = "az.compression.type";
    private static final String COMPRESSION_TYPE_DOC =
        "Compression type for file written to Azure. Applied when using JsonFormat or ByteArrayFormat.";
    private static final String COMPRESSION_TYPE_DISPLAY = "Compression Type";
    private static final String COMPRESSION_TYPE_DEFAULT = CompressionType.NONE.name;
    public static final String BEHAVIOR_ON_NULL_VALUES_CONFIG = "behavior.on.null.values";
    private static final String BEHAVIOR_ON_NULL_VALUES_DOC =
        "How to handle records with a null value (i.e. Kafka tombstone records).";
    private static final String BEHAVIOR_ON_NULL_VALUES_DISPLAY = "Behavior for null-valued records";
    private static final String BEHAVIOR_ON_NULL_VALUES_DEFAULT =
        AzureStorageSinkConnectorConfig.BehaviorOnNullValues.FAIL.name();
    public static final String PARTITIONER_MAX_OPEN_FILES_CONFIG = "partitioner.max.open.files";
    private static final int PARTITIONER_MAX_OPEN_FILES_DEFAULT = -1;
    public static final String ROTATE_FILE_ON_PARTITION_CHANGE_CONFIG = "rotate.file.on.partition.change";
    private static final boolean ROTATE_FILE_ON_PARTITION_CHANGE_DEFAULT = true;
    public static final String MAX_FILE_SCAN_LIMIT_CONFIG = "max.files.scan.limit";
    private static final String MAX_FILE_SCAN_LIMIT_DEFAULT = "100";
    private static final String AZURE_COMMON_GROUP = "Azure Common";
    protected static final Recommender PARTITIONER_CLASS_RECOMMENDER = Recommenders.anyOf(
        new Object[]{
            DefaultPartitioner.class,
            HourlyPartitioner.class,
            DailyPartitioner.class,
            TimeBasedPartitioner.class,
            FieldPartitioner.class
        }
    );
    private static final ParentValueRecommender AVRO_COMPRESSION_RECOMMENDER = new ParentValueRecommender(
        "format.class", AvroFormat.class, AVRO_SUPPORTED_CODECS
    );
    private final Map<String, ComposableConfig> propertyToConfig;
    private final PartitionerConfig partitionerConfig;
    private final Set<AbstractConfig> allConfigs;
    private final AzureStorageCommonConfig commonConfig;
    private String connectorVersion = "";

    public AzureStorageSinkConnectorConfig(Map<String, String> props) {
        this(
            AzureStorage.class,
            "The underlying storage layer.",
            "Store's connection URL, if applicable.",
            configDef(),
            props
        );
    }

    public AzureStorageSinkConnectorConfig(
        Class<? extends Storage> storageClassDefault,
        String storageClassDoc,
        String storeUrlDoc,
        ConfigDef configDef,
        Map<String, String> props
    ) {
        super(configDef, props);
        this.validateTimezone(props);
        this.propertyToConfig = new HashMap<>();
        this.allConfigs = new HashSet<>();
        this.partitionerConfig = new PartitionerConfig(
            PartitionerConfig.newConfigDef(PARTITIONER_CLASS_RECOMMENDER), this.originalsStrings()
        );
        this.commonConfig = new AzureStorageCommonConfig(
            AzureStorageCommonConfig.newConfigDef(storageClassDefault, storageClassDoc, storeUrlDoc),
            this.originalsStrings()
        );
        this.addToGlobal(this.partitionerConfig);
        this.addToGlobal(this.commonConfig);
        this.addToGlobal(this);
    }

    public static ConfigDef configDef() {
        return configDef(
            AzureStorage.class,
            "The underlying storage layer.",
            "Store's connection URL, if applicable.",
            Arrays.asList(AvroFormat.class, ByteArrayFormat.class, JsonFormat.class, ParquetFormat.class)
        );
    }

    public static ConfigDef configDef(
        Class storageClassDefault,
        String storageClassDoc,
        String storeUrlDoc,
        List<Class<? extends Format>> recommendedFormats
    ) {
        ConfigDef configDef = AzureStorageCommonConfig.newConfigDef(storageClassDefault, storageClassDoc, storeUrlDoc);
        addAllConfigKeys(
            configDef,
            StorageSinkConnectorConfig.newConfigDef(
                Recommenders.anyOf(recommendedFormats), AVRO_COMPRESSION_RECOMMENDER
            )
        );
        String connectorGroup = "Connector";
        int latestOrderInGroup = configDef.configKeys()
            .values()
            .stream()
            .filter(c -> connectorGroup.equalsIgnoreCase(c.group))
            .map(c -> c.orderInGroup)
            .max(Integer::compare)
            .orElse(0);
        StorageSinkConnectorConfig.enableParquetConfig(
            configDef,
            new AzureStorageSinkConnectorConfig.ParquetCodecRecommender(),
            connectorGroup,
            latestOrderInGroup
        );
        addAzureCommonConfigs(configDef);
        addAllConfigKeys(configDef, PartitionerConfig.newConfigDef(PARTITIONER_CLASS_RECOMMENDER));
        return configDef;
    }

    private static ConfigDef addAzureCommonConfigs(ConfigDef configDef) {
        int orderInGroup = 0;
        return configDef.define(
            "format.bytearray.extension",
            Type.STRING,
            ".bin",
            Importance.LOW,
            "Output file extension for when using the ByteArrayFormat.",
            "Azure Common",
            orderInGroup++,
            Width.LONG,
            "ByteArrayFormat Output File Extension"
        )
            .define(
            "format.bytearray.separator",
            Type.STRING,
            FORMAT_BYTEARRAY_LINE_SEPARATOR_DEFAULT,
            Importance.LOW,
            FORMAT_BYTEARRAY_LINE_SEPARATOR_DOC,
            "Azure Common",
            orderInGroup++,
            Width.LONG,
            "ByteArrayFormat Line Separator"
        )
            .define(
            "az.compression.type",
            Type.STRING,
            COMPRESSION_TYPE_DEFAULT,
            Validators.oneOf(CompressionType.class),
            Importance.LOW,
            "Compression type for file written to Azure. Applied when using JsonFormat or ByteArrayFormat.",
            "Azure Common",
            orderInGroup++,
            Width.LONG,
            "Compression Type",
            Recommenders.anyOf(
                new Object[]{CompressionType.class, (Function<String, String>)Strings::toLowerCase}
            )
        )
            .define(
            "behavior.on.null.values",
            Type.STRING,
            BEHAVIOR_ON_NULL_VALUES_DEFAULT,
            Validators.oneStringOf(
                Arrays.stream(AzureStorageSinkConnectorConfig.BehaviorOnNullValues.values())
                    .map(Enum::name)
                    .collect(Collectors.toList()),
                false
            ),
            Importance.LOW,
            "How to handle records with a null value (i.e. Kafka tombstone records).",
            "Azure Common",
            orderInGroup++,
            Width.SHORT,
            "Behavior for null-valued records",
            Recommenders.enumValues(
                AzureStorageSinkConnectorConfig.BehaviorOnNullValues.class,
                new AzureStorageSinkConnectorConfig.BehaviorOnNullValues[0]
            )
        )
            .defineInternal("partitioner.max.open.files", Type.INT, -1, Importance.LOW)
            .defineInternal("max.files.scan.limit", Type.INT, "100", Importance.LOW)
            .defineInternal("rotate.file.on.partition.change", Type.BOOLEAN, true, Importance.LOW);
    }

    public AzureStorageSinkConnectorConfig.BehaviorOnNullValues behaviorOnNullValue() {
        return AzureStorageSinkConnectorConfig.BehaviorOnNullValues.valueOf(
            this.getString("behavior.on.null.values").toUpperCase()
        );
    }

    public String byteArrayExtension() {
        return this.getString("format.bytearray.extension");
    }

    public CompressionType compressionType() {
        return CompressionType.forName(this.getString("az.compression.type"));
    }

    public String formatByteArrayLineSeparator() {
        return this.originalsStrings().containsKey("format.bytearray.separator")
            ? (String)this.originalsStrings().get("format.bytearray.separator")
            : System.lineSeparator();
    }

    public String name() {
        return (String)this.originalsStrings().get("name");
    }

    public CompressionCodecName parquetCompressionCodecName() {
        return this.getString("parquet.codec").equalsIgnoreCase("none")
            ? CompressionCodecName.fromConf(null)
            : CompressionCodecName.fromConf(this.getString("parquet.codec"));
    }

    public StorageSchemaCompatibility schemaCompatibility() {
        return StorageSchemaCompatibility.getCompatibility(this.getString("schema.compatibility").toUpperCase());
    }

    public String directoryDelimiter() {
        return this.commonConfig.directoryDelimiter();
    }

    public String fileDelimiter() {
        return this.commonConfig.fileDelimiter();
    }

    public Class<? extends AzureStorage> storageClass() {
        return this.commonConfig.storageClass();
    }

    public String storeUrl() {
        return this.commonConfig.storeUrl();
    }

    public String getConnectorVersion() {
        return this.connectorVersion;
    }

    public void setConnectorVersion(String connectorVersion) {
        this.connectorVersion = connectorVersion;
    }

    public String topicsDir() {
        return this.commonConfig.topicsDir();
    }

    public int filenameOffsetZeroPadWidth() {
        return this.getInt("filename.offset.zero.pad.width");
    }

    public int flushSize() {
        return this.getInt("flush.size");
    }

    public int partitionerMaxOpenFiles() {
        return this.getInt("partitioner.max.open.files");
    }

    public boolean rotateFileOnPartitionChange() {
        return this.getBoolean("rotate.file.on.partition.change");
    }

    @SuppressWarnings("unchecked")
    public Class<Format<AzureStorageSinkConnectorConfig, String>> formatClass() {
        return (Class<Format<AzureStorageSinkConnectorConfig, String>>)(Class<?>)this.getClass("format.class");
    }

    public long retryBackOff() {
        return this.getLong("retry.backoff.ms");
    }

    public long rotateIntervalMs() {
        return this.getLong("rotate.interval.ms");
    }

    public long rotateScheduleIntervalMs() {
        return this.getLong("rotate.schedule.interval.ms");
    }

    public long shutdownTimeout() {
        return this.getLong("shutdown.timeout.ms");
    }

    @SuppressWarnings("unchecked")
    public Class<? extends Partitioner<?>> partitionerClass() {
        return (Class<? extends Partitioner<?>>)(Class<?>)this.getClass("partitioner.class");
    }

    public String partitionerDurationMs() {
        return this.getString("partition.duration.ms");
    }

    public String partitionerFieldName() {
        return this.getString("partition.field.name");
    }

    public String partitionerPathFormat() {
        return this.getString("path.format");
    }

    public DateTimeZone partitionerTimeZone() {
        return DateTimeZone.forID(this.getString("timezone"));
    }

    public Object get(String key) {
        ComposableConfig config = this.propertyToConfig.get(key);
        if (config == null) {
            throw new ConfigException(String.format("Unknown configuration '%s'", key));
        } else {
            return config == this ? super.get(key) : config.get(key);
        }
    }

    public Map<String, ?> plainValues() {
        Map<String, Object> map = new HashMap<>();

        for (AbstractConfig config : this.allConfigs) {
            map.putAll(config.values());
        }

        return map;
    }

    protected void addToGlobal(AbstractConfig config) {
        this.allConfigs.add(config);

        for (String key : config.values().keySet()) {
            this.propertyToConfig.put(key, (ComposableConfig)config);
        }
    }

    private void validateTimezone(Map<String, String> props) {
        String timezone = props.getOrDefault("timezone", "");
        String rotateScheduleIntervalMsStr = props.get("rotate.schedule.interval.ms");
        long rotateScheduleIntervalMs = rotateScheduleIntervalMsStr == null
            ? -1L
            : Long.parseLong(rotateScheduleIntervalMsStr);
        if (rotateScheduleIntervalMs > 0L && timezone.isEmpty()) {
            throw new ConfigException(
                String.format("%s configuration must be set when using %s", "timezone", "rotate.schedule.interval.ms")
            );
        }
    }

    protected static void addAllConfigKeys(ConfigDef container, ConfigDef other) {
        for (ConfigKey key : other.configKeys().values()) {
            container.define(key);
        }
    }

    public enum BehaviorOnNullValues {
        IGNORE,
        FAIL;
    }

    public static class EmptyStringValidator implements Validator {
        public void ensureValid(String name, Object value) {
            if (StringUtils.isNotBlank((String)value)) {
                throw new ConfigException(name + " must be blank");
            }
        }

        @Override
        public String toString() {
            return "should be an empty string";
        }
    }

    public static class ParquetCodecRecommender extends ParentValueRecommender implements Validator {
        public static final Map<String, CompressionCodecName> TYPES_BY_NAME = Arrays.stream(
            CompressionCodecName.values()
        )
            .filter(c -> !CompressionCodecName.UNCOMPRESSED.equals(c))
            .collect(Collectors.toMap(c -> c.name().toLowerCase(), Function.identity()));
        public static final List<String> ALLOWED_VALUES = new ArrayList<>(TYPES_BY_NAME.keySet());

        public ParquetCodecRecommender() {
            super("format.class", ParquetFormat.class, ALLOWED_VALUES.toArray());
        }

        public void ensureValid(String name, Object compressionCodecName) {
            String compressionCodecNameString = ((String)compressionCodecName).trim();
            if (!TYPES_BY_NAME.containsKey(compressionCodecNameString)) {
                throw new ConfigException(name, compressionCodecName, "Value must be one of: " + ALLOWED_VALUES);
            }
        }

        public String toString() {
            return "[" + String.join(", ", ALLOWED_VALUES) + "]";
        }

        static {
            TYPES_BY_NAME.put("none", CompressionCodecName.UNCOMPRESSED);
            Collections.reverse(ALLOWED_VALUES);
        }
    }

    public static class PasswordValidator implements Validator {
        public void ensureValid(String name, Object value) {
            Password password = (Password)value;
            if (password == null || StringUtils.isBlank(password.value())) {
                throw new ConfigException(name + " must be non-null and non-blank");
            }
        }

        @Override
        public String toString() {
            return "password must be non-blank";
        }
    }
}

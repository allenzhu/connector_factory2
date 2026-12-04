package io.automq.connect.cloud.storage.source;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.jcustenborder.kafka.connect.utils.jackson.ObjectMapperFactory;
import com.google.common.base.Strings;
import com.google.re2j.Pattern;
import com.google.re2j.PatternSyntaxException;
import com.opencsv.CSVParser;
import com.opencsv.enums.CSVReaderNullFieldIndicator;

import io.automq.connect.cloud.storage.errorhandler.handlers.ErrorHandler;
import io.automq.connect.cloud.storage.errorhandler.handlers.IgnoreErrorHandler;
import io.automq.connect.cloud.storage.errorhandler.handlers.LogAndContinueErrorHandler;
import io.automq.connect.cloud.storage.errorhandler.handlers.ReThrowErrorHandler;
import io.automq.connect.cloud.storage.source.format.CloudStorageCsvFormat;
import io.automq.connect.storage.partitioner.DailyPartitioner;
import io.automq.connect.storage.partitioner.DefaultPartitioner;
import io.automq.connect.storage.partitioner.FieldPartitioner;
import io.automq.connect.storage.partitioner.HourlyPartitioner;
import io.automq.connect.storage.partitioner.Partitioner;
import io.automq.connect.storage.partitioner.TimeBasedPartitioner;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.validators.Validators;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

public class StorageSourceConnectorConfig extends AbstractConfig {
    private static final Logger log = LoggerFactory.getLogger(StorageSourceConnectorConfig.class);
    private static final ObjectMapper MAPPER = ObjectMapperFactory.INSTANCE;
    private static final String CSV_GROUP = "csv";
    public static final String MODE_CONFIG = "mode";
    public static final String MODE_DOC = "The connector's operation mode.";
    public static final String MODE_DEFAULT = Mode.RESTORE_BACKUP.name();
    public static final String MODE_DISPLAY = "Operation Mode";
    public static final String TOPIC_REGEX_LIST_CONFIG = "topic.regex.list";
    public static final String TOPIC_REGEX_LIST_DOC =
        "A comma-separated list of pairs of type '<kafka topic>:<regex>' that is used to map"
            + " file paths to Kafka topics. An example might be `topic1:.*\\.json` to source"
            + " all files ending in .json to a kafka topic named topic1. You can specify"
            + " multiple of these topic:regex mappings to sending sets of files to different"
            + " topics. Any files that aren't mapped by a regex will be ignored and not "
            + " sourced. The `topic.regex.list` property matches the full path (for example,"
            + " `folder/file.txt`), not just the filename.";
    public static final String TOPIC_REGEX_LIST_DISPLAY = "Kafka Topic Regex";
    public static final String TASK_BATCH_SIZE_CONFIG = "task.batch.size";
    public static final String TASK_BATCH_SIZE_DOC =
        "The number of files assigned to each task at a time";
    public static final int TASK_BATCH_SIZE_DEFAULT = 10;
    public static final int TASK_BATCH_SIZE_MIN = 1;
    public static final int TASK_BATCH_SIZE_MAX = 2000;
    public static final String TASK_BATCH_SIZE_DISPLAY = "Task Batch Size";
    public static final String BUCKET_SCAN_EXECUTOR_THREADS = "bucket.scan.executor.threads";
    public static final String BUCKET_SCAN_EXECUTOR_THREADS_DISPLAY = "Bucket scan threads";
    public static final String BUCKET_SCAN_EXECUTOR_THREAD_DOC =
        "Number of threads to scan the bucket's folders in parallel. To get better performance"
            + " , files should be distributed among multiple folders under root/topic"
            + " directory. E.g. -> In case of topics->{dir1, dir2, dir3, dir4, dir5} connector"
            + " will start scanning dir1, dir2, dir3, dir4, dir5 in parallel if `Bucket scan"
            + " threads` is set to 5";
    public static final int BUCKET_SCAN_EXECUTOR_THREAD_DEFAULT = 5;
    public static final String BUCKET_SCAN_PARALLEL_ENABLED = "bucket.scan.parallel.enabled";
    public static final String BUCKET_SCAN_PARALLEL_ENABLED_DISPLAY =
        "Bucket scan parallel enabled";
    public static final String BUCKET_SCAN_PARALLEL_ENABLED_DOC =
        "Enable parallel bucket scanning. When true, scans top-level folders concurrently using"
            + " a thread pool with ``bucket.scan.executor.threads`` threads. When false, uses"
            + " sequential scanning with a single thread scanning all of the files in the"
            + " bucket.";
    public static final boolean BUCKET_SCAN_PARALLEL_ENABLED_DEFAULT = true;
    public static final String STARTING_TIMESTAMP_CONFIG = "file.discovery.starting.timestamp";
    public static final String STARTING_TIMESTAMP_DOC =
        "A unix timestamp that denotes where to start processing files. Any file encountered"
            + " with a creation time earlier than this will be ignored";
    public static final long STARTING_TIMESTAMP_DEFAULT = 0L;
    public static final String STARTING_TIMESTAMP_DISPLAY = "File Discovery Starting Timestamp";
    public static final String BUCKET_LISTING_MAX_OBJECTS_THRESHOLD_CONFIG =
        "bucket.listing.max.objects.threshold";
    public static final String BUCKET_LISTING_MAX_OBJECTS_THRESHOLD_DOC =
        "\t\n"
            + "An integer that represents the max number of objects the connector will index"
            + " from the bucket at a time before automatically failing. A value of -1"
            + " indicatees no limit.";
    public static final int BUCKET_LISTING_MAX_OBJECTS_THRESHOLD_DEFAULT = -1;
    public static final String BUCKET_LISTING_MAX_OBJECTS_THRESHOLD_DISPLAY =
        "Bucket Listing Max Objects Threshold";
    public static final String STORE_URL_CONFIG = "store.url";
    public static final String STORE_URL_DOC = "Store's connection URL, if applicable.";
    public static final String STORE_URL_DEFAULT = null;
    public static final String STORE_URL_DISPLAY = "Store Url";
    public static final String TOPICS_DIR_CONFIG = "topics.dir";
    public static final String TOPICS_DIR_DEFAULT = "topics";
    public static final String TOPICS_DIR_DOC =
        "Top level directory where data was stored to be re-ingested by Kafka.";
    private static final String TOPICS_DIR_DISPLAY = "Topics Directory";
    public static final String DIRECTORY_DELIM_CONFIG = "directory.delim";
    public static final String DIRECTORY_DELIM_DEFAULT = "/";
    public static final String DIRECTORY_DELIM_DOC = "Directory delimiter pattern.";
    private static final String DIRECTORY_DELIM_DISPLAY = "Directory Delimiter Character";
    public static final String BEHAVIOR_ON_ERROR_CONFIG = "behavior.on.error";
    public static final String BEHAVIOR_ON_ERROR_DEFAULT = ErrorBehaviour.FAIL.name().toLowerCase();
    private static final String BEHAVIOR_ON_ERROR_DOC =
        "Error handling behavior setting for storage connectors. Must be configured to one of"
            + " the following:\n"
            + "``fail``\n"
            + ErrorBehaviour.FAIL.getDesc()
            + "``ignore``\n"
            + ErrorBehaviour.IGNORE.getDesc()
            + "``log``\n"
            + ErrorBehaviour.LOG.getDesc();
    private static final String BEHAVIOR_ON_ERROR_DISPLAY = "Behavior On Errors";
    public static final String BYTE_ARRAY_EXTENSION_CONFIG = "format.bytearray.extension";
    public static final String BYTE_ARRAY_EXTENSION_DEFAULT = ".bin";
    public static final String BYTE_ARRAY_EXTENSION_DOC =
        String.format(
            "Output file extension for Byte Array Format. Defaults to ``%s``.", ".bin");
    public static final String BYTE_ARRAY_EXTENSION_DISPLAY = "Byte Array File Extension";
    public static final String BYTE_ARRAY_LINE_SEPARATOR_CONFIG = "format.bytearray.separator";
    public static final String BYTE_ARRAY_LINE_SEPARATOR_DOC =
        "String inserted between records for ByteArrayFormat. Defaults to"
            + " ``System.lineSeparator()`` and may contain escape sequences like ``\\n"
            + "``. An input record that contains the line separator looks like multiple records"
            + " in the storage object output.";
    public static final String FORMAT_BYTEARRAY_LINE_SEPARATOR_DEFAULT = System.lineSeparator();
    public static final String FORMAT_BYTEARRAY_LINE_SEPARATOR_DISPLAY =
        "Byte Array Line Separator";
    public static final String JSON_SCHEMA_ENABLE = "format.json.schema.enable";
    public static final String JSON_SCHEMA_ENABLE_DOC =
        "Enable reading of JSON messages with schema embedded.";
    public static final String JSON_SCHEMA_ENABLE_DISPLAY = "Enable Embedded JSON Schema";
    public static final String FILE_METADATA_HEADERS_ENABLE_CONFIG = "file.metadata.headers.enable";
    public static final boolean FILE_METADATA_HEADERS_ENABLE_DEFAULT = false;
    public static final String FILE_METADATA_HEADERS_ENABLE_DOC =
        "When true, the connector emits Kafka record headers per record describing the source"
            + " file: name, full path, last-modified timestamp, size, and (where the storage"
            + " service exposes it) creation timestamp. Headers with missing underlying values"
            + " are omitted. This feature is only active in GENERIC mode; setting it to true in"
            + " RESTORE_BACKUP mode (the default) has no effect. Default is false.";
    public static final String FILE_METADATA_HEADERS_ENABLE_DISPLAY =
        "Include file metadata in record headers";
    public static final String FORMAT_CLASS_CONFIG = "format.class";
    public static final String FORMAT_CLASS_DOC =
        "Class responsible for converting storage objects to source records.";
    public static final String FORMAT_CLASS_DISPLAY = "Format class";
    public static final String RECORD_BATCH_MAX_SIZE_CONFIG = "record.batch.max.size";
    public static final String RECORD_BATCH_MAX_SIZE_DOC =
        "The maximum amount of records to return each time storage is polled.";
    public static final int RECORD_BATCH_MAX_SIZE_DEFAULT = 200;
    public static final String RECORD_BATCH_MAX_SIZE_DISPLAY = "Record Batch Max Size";
    public static final String POLL_INTERVAL_MS_CONFIG = "poll.interval.ms";
    public static final Long POLL_INTERVAL_MS_DEFAULT = TimeUnit.MINUTES.toMillis(1L);
    public static final String POLL_INTERVAL_MS_DOC =
        "Frequency in milliseconds to poll for new or removed folders. This may result in"
            + " updated task configurations starting to poll for data in added folders or"
            + " stopping polling for data in removed folders.";
    public static final String POLL_INTERVAL_MS_DISPLAY =
        "Metadata Change Monitoring Interval (ms)";
    public static final String SCHEMA_CACHE_SIZE_CONFIG = "schema.cache.size";
    public static final String SCHEMA_CACHE_SIZE_DOC =
        "The size of the schema cache used in the Avro converter.";
    public static final int SCHEMA_CACHE_SIZE_DEFAULT = 50;
    public static final String SCHEMA_CACHE_SIZE_DISPLAY = "Schema Cache Size";
    public static final String PARTITIONER_CLASS_CONFIG = "partitioner.class";
    public static final Class<DefaultPartitioner> PARTIONER_CLASS_DEFAULT =
        DefaultPartitioner.class;
    public static final String PARTITIONER_CLASS_DOC =
        "The partitioner to use when reading data to the store.";
    private static final String PARTITIONER_CLASS_DISPLAY = "Partitioner Class";
    public static final String PARTITION_FIELD_NAME_CONFIG = "partition.field.name";
    public static final String PARTITION_FIELD_NAME_DOC =
        "The name of the partitioning fields when FieldPartitioner is used.";
    public static final String PARTITION_FIELD_NAME_DEFAULT = "";
    private static final String PARTITION_FIELD_NAME_DISPLAY = "Partition Field Names";
    public static final String PARSE_ERROR_TOPIC_PREFIX_CONFIG = "parse.error.topic.prefix";
    public static final String PARSE_ERROR_TOPIC_PREFIX_DOC =
        "Topic name prefix for topic where records with error information would be published,"
            + " whenever connector encounters a malformed file.";
    public static final String PARSE_ERROR_TOPIC_PREFIX_DEFAULT = "error";
    private static final String PARSE_ERROR_TOPIC_PREFIX_DISPLAY = "Error Topic Prefix";
    public static final String PATH_FORMAT_CONFIG = "path.format";
    public static final String PATH_FORMAT_DEFAULT = "";
    public static final String PATH_FORMAT_DOC =
        "This configuration that was used to set the format of the data directories when"
            + " partitioning with a TimeBasedPartitioner. For example, if you set"
            + " ``path.format`` to ``'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH``, then a valid"
            + " data directories would be: ``/year=2015/month=12/day=07/hour=15/``.";
    private static final String PATH_FORMAT_DISPLAY = "Partition Path Format";
    public static final String VALUE_SCHEMA_CONF = "value.schema";
    static final String VALUE_SCHEMA_DOC = "The schema for the value written to Kafka.";
    static final String VALUE_SCHEMA_DISPLAY = "Value schema";
    public static final String CSV_SKIP_LINES_CONF = "csv.skip.lines";
    public static final String CSV_SKIP_LINES_DISPLAY = "Skip lines";
    public static final int CSV_SKIP_LINES_DEFAULT = 0;
    public static final String CSV_SKIP_LINES_DOC =
        "Number of lines to skip in the beginning of the file.";
    public static final String CSV_USE_RFC_4180_PARSER_CONF = "csv.rfc.4180.parser.enabled";
    public static final String CSV_USE_RFC_4180_PARSER_DISPLAY =
        "Flag to determine if the RFC 4180 should be used instead.";
    public static final Object CSV_USE_RFC_4180_PARSER_DEFAULT = true;
    public static final String CSV_USE_RFC_4180_PARSER_DOC =
        "Flag to determine if the RFC 4180 parser should be used instead of the default"
            + " parser.";
    public static final String CSV_SEPARATOR_CHAR_CONF = "csv.separator.char";
    public static final String CSV_SEPARATOR_CHAR_DISPLAY = "Separator Character";
    public static final int CSV_SEPARATOR_CHAR_DEFAULT = 44;
    public static final String CSV_SEPARATOR_CHAR_DOC =
        "The character that separates each field in the form of an integer. Typically in a CSV"
            + " this is a ,(44) character. A TSV would use a tab(9) character.";
    public static final String CSV_QUOTE_CHAR_CONF = "csv.quote.char";
    public static final String CSV_QUOTE_CHAR_DISPLAY = "Quote Character";
    public static final int CSV_QUOTE_CHAR_DEFAULT = 34;
    public static final String CSV_QUOTE_CHAR_DOC =
        "The character that is used to quote a field. This typically happens when the"
            + " csv.separator.char character is within the data.";
    public static final String CSV_ESCAPE_CHAR_CONF = "csv.escape.char";
    public static final String CSV_ESCAPE_CHAR_DISPLAY = "Escape Character";
    public static final int CSV_ESCAPE_CHAR_DEFAULT = 92;
    public static final String CSV_ESCAPE_CHAR_DOC =
        "The character as an integer to use when a special character is encountered. The"
            + " default escape character is typically a \\(92)";
    public static final String CSV_STRICT_QUOTES_CONF = "csv.strict.quotes";
    public static final String CSV_STRICT_QUOTES_DISPLAY = "Strict Quotes";
    public static final boolean CSV_STRICT_QUOTES_DEFAULT = false;
    public static final String CSV_STRICT_QUOTES_DOC =
        "Sets the strict quotes setting - if true, characters outside the quotes are ignored.";
    public static final String CSV_IGNORE_LEADING_WHITESPACE_CONF = "csv.ignore.leading.whitespace";
    public static final String CSV_IGNORE_LEADING_WHITESPACE_DISPLAY = "Ignore leading whitespace";
    public static final boolean CSV_IGNORE_LEADING_WHITESPACE_DEFAULT = true;
    public static final String CSV_IGNORE_LEADING_WHITESPACE_DOC =
        "Sets the ignore leading whitespace setting - if true, white space in front of a quote"
            + " in a field is ignored.";
    public static final String CSV_IGNORE_QUOTATIONS_CONF = "csv.ignore.quotations";
    public static final String CSV_IGNORE_QUOTATIONS_DISPLAY = "Ignore quotations";
    public static final boolean CSV_IGNORE_QUOTATIONS_DEFAULT = false;
    public static final String CSV_IGNORE_QUOTATIONS_DOC =
        "Sets the ignore quotations mode - if true, quotations are ignored.";
    public static final String CSV_KEEP_CARRIAGE_RETURN_CONF = "csv.keep.carriage.return";
    public static final String CSV_KEEP_CARRIAGE_RETURN_DISPLAY = "Preserve Carriage Return?";
    public static final boolean CSV_KEEP_CARRIAGE_RETURN_DEFAULT = false;
    public static final String CSV_KEEP_CARRIAGE_RETURN_DOC =
        "Flag to determine if the carriage return at the end of the line should be maintained."
            + " ";
    public static final String CSV_NULL_FIELD_INDICATOR_CONF = "csv.null.field.indicator";
    public static final String CSV_NULL_FIELD_INDICATOR_DISPLAY = "Null field indicator";
    public static final String CSV_NULL_FIELD_INDICATOR_DEFAULT =
        CSVParser.DEFAULT_NULL_FIELD_INDICATOR.name();
    public static final String CSV_NULL_FIELD_INDICATOR_DOC =
        "Indicator to determine how the CSV Reader can determine if a field is null. Valid"
            + " values are "
            + Arrays.toString(CSVReaderNullFieldIndicator.values())
            + ". For more information see"
            + " http://opencsv.sourceforge.net/apidocs/com/opencsv/enums/CSVReaderNullFieldIndicator.html.";
    public static final String CSV_FIRST_ROW_AS_HEADER_CONF = "csv.first.row.as.header";
    public static final String CSV_FIRST_ROW_AS_HEADER_DISPLAY = "Treat first row as header.";
    public static final boolean CSV_FIRST_ROW_AS_HEADER_DEFAULT = true;
    public static final String CSV_FIRST_ROW_AS_HEADER_DOC =
        "Flag to indicate if the fist row of data contains the header of the file. If true the"
            + " position of the columns will be determined by the first row to the CSV. The"
            + " column position will be inferred from the position of the schema supplied in"
            + " `value.schema`. If set to true the number of columns must be greater than or"
            + " equal to the number of fields in the schema.";
    public static final String CSV_CHARSET_CONF = "csv.file.charset";
    public static final String CSV_CHARSET_DISPLAY = "File character set.";
    public static final String CSV_CHARSET_DEFAULT = StandardCharsets.UTF_8.name();
    public static final String CSV_CHARSET_DOC = "Character set to read wth file with.";
    public static final String CSV_CASE_SENSITIVE_FIELD_NAMES_CONF =
        "csv.case.sensitive.field.names";
    public static final String CSV_CASE_SENSITIVE_FIELD_NAMES_DISPLAY =
        "Case sensitive field names.";
    public static final String CSV_CASE_SENSITIVE_FIELD_NAMES_DOC =
        "Flag to determine if the field names in the header row should be treated as case"
            + " sensitive.";
    public static final boolean CSV_CASE_SENSITIVE_FIELD_NAMES_DEFAULT = false;
    public static final String FOLDERS_CONFIG = "folders";
    public static final String FILE_NAME_REGEX_PATTERN = "filename.regex";
    private static final String FILE_NAME_REGEX_PATTERN_DEFAULT = "(.+)\\+(\\d+)\\+.+$";
    static Predicate<Object> IS_GENERIC = v -> v != null && Mode.of((String) v) == Mode.GENERIC;
    static Predicate<Object> IS_RESTORE =
        v -> v == null || Mode.of((String) v) == Mode.RESTORE_BACKUP;
    public static final String TOPIC_REGEX_GROUP = "Topic";
    public static final String CONNECTOR_GROUP = "Connector";
    public static final String PARTITIONER_GROUP = "Partitioner";
    public static final String STORAGE_GROUP = "Storage";
    public static final String HEADERS_GROUP = "Headers";
    private ErrorHandler errorHandler;
    private String pathFormat;
    private int taskId;
    private Schema valueSchema;
    private String connectorVersion = "";

    public StorageSourceConnectorConfig(Map<String, String> props) {
        this(StorageSourceConnectorConfig.config(), props);
    }

    protected StorageSourceConnectorConfig(ConfigDef configDef, Map<String, String> props) {
        super(configDef, props);
        this.configureErrorHandler();
        Mode mode = Mode.of(props.getOrDefault(MODE_CONFIG, MODE_DEFAULT));
        if (mode == Mode.RESTORE_BACKUP) {
            this.pathFormat = this.getString(PATH_FORMAT_CONFIG);
        }
        this.taskId = props.get("task.id") != null ? Integer.parseInt(props.get("task.id")) : -1;
        this.valueSchema = StorageSourceConnectorConfig.readSchema(props.get(VALUE_SCHEMA_CONF));
    }

    public static ConfigDef config() {
        ConfigDef configDef = new ConfigDef();
        StorageSourceConnectorConfig.addStorageConfigs(configDef);
        StorageSourceConnectorConfig.addConnectorConfigs(configDef);
        StorageSourceConnectorConfig.addPartitionerConfigs(configDef);
        StorageSourceConnectorConfig.addGenericConfig(configDef);
        configDef.define(
            new ConfigDef.ConfigKey(
                FOLDERS_CONFIG,
                ConfigDef.Type.LIST,
                Collections.emptyList(),
                null,
                ConfigDef.Importance.HIGH,
                "",
                "",
                -1,
                ConfigDef.Width.NONE,
                FOLDERS_CONFIG,
                Collections.emptyList(),
                Recommenders.visibleIf((String) MODE_CONFIG, (Object) false),
                true));
        configDef.define(
            new ConfigDef.ConfigKey(
                FILE_NAME_REGEX_PATTERN,
                ConfigDef.Type.STRING,
                (Object) FILE_NAME_REGEX_PATTERN_DEFAULT,
                null,
                ConfigDef.Importance.MEDIUM,
                "",
                "",
                -1,
                ConfigDef.Width.NONE,
                FOLDERS_CONFIG,
                Collections.emptyList(),
                Recommenders.visibleIf((String) MODE_CONFIG, (Object) false),
                true));
        return configDef;
    }

    public static void addGenericConfig(ConfigDef configDef) {
        StorageSourceConnectorConfig.addTopicRegexConfig(configDef);
        StorageSourceConnectorConfig.addGenericConnectorConfigs(configDef);
    }

    private static void addGenericConnectorConfigs(ConfigDef configdef) {
        int orderInGroup = 0;
        ConfigDef.Recommender genericMode = Recommenders.visibleIf(MODE_CONFIG, IS_GENERIC);
        configdef.define(
            TASK_BATCH_SIZE_CONFIG,
            ConfigDef.Type.INT,
            10,
            Validators.between(1, 2000),
            ConfigDef.Importance.MEDIUM,
            TASK_BATCH_SIZE_DOC,
            STORAGE_GROUP,
            ++orderInGroup,
            ConfigDef.Width.LONG,
            TASK_BATCH_SIZE_DISPLAY,
            genericMode);
        configdef.define(
            STARTING_TIMESTAMP_CONFIG,
            ConfigDef.Type.LONG,
            0L,
            Validators.atLeast(0),
            ConfigDef.Importance.MEDIUM,
            STARTING_TIMESTAMP_DOC,
            STORAGE_GROUP,
            ++orderInGroup,
            ConfigDef.Width.LONG,
            STARTING_TIMESTAMP_DISPLAY,
            genericMode);
        configdef.define(
            BUCKET_LISTING_MAX_OBJECTS_THRESHOLD_CONFIG,
            ConfigDef.Type.INT,
            -1,
            ConfigDef.Importance.MEDIUM,
            BUCKET_LISTING_MAX_OBJECTS_THRESHOLD_DOC,
            CONNECTOR_GROUP,
            ++orderInGroup,
            ConfigDef.Width.LONG,
            BUCKET_LISTING_MAX_OBJECTS_THRESHOLD_DISPLAY,
            genericMode);
        configdef.define(
            PARSE_ERROR_TOPIC_PREFIX_CONFIG,
            ConfigDef.Type.STRING,
            PARSE_ERROR_TOPIC_PREFIX_DEFAULT,
            ConfigDef.Importance.MEDIUM,
            PARSE_ERROR_TOPIC_PREFIX_DOC,
            CONNECTOR_GROUP,
            ++orderInGroup,
            ConfigDef.Width.LONG,
            PARSE_ERROR_TOPIC_PREFIX_DISPLAY,
            genericMode);
        configdef.define(
            BUCKET_SCAN_EXECUTOR_THREADS,
            ConfigDef.Type.INT,
            5,
            Validators.atLeast(1),
            ConfigDef.Importance.MEDIUM,
            BUCKET_SCAN_EXECUTOR_THREAD_DOC,
            CONNECTOR_GROUP,
            ++orderInGroup,
            ConfigDef.Width.LONG,
            BUCKET_SCAN_EXECUTOR_THREADS_DISPLAY,
            genericMode);
        StorageSourceConnectorConfig.addCsvGroup(configdef);
    }

    private static ConfigDef addCsvGroup(ConfigDef parentConfig) {
        int orderIngroup = 0;
        parentConfig
                    .define(
                        VALUE_SCHEMA_CONF,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        (ConfigDef.Validator)
                            new GenericValidator(
                                (name, value) ->
                                    StorageSourceConnectorConfig.readSchema(
                                        (String) value),
                                () -> "valid schema string"),
                        ConfigDef.Importance.MEDIUM,
                        VALUE_SCHEMA_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        VALUE_SCHEMA_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_SKIP_LINES_CONF,
                        ConfigDef.Type.INT,
                        (Object) 0,
                        ConfigDef.Importance.LOW,
                        CSV_SKIP_LINES_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_SKIP_LINES_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_SEPARATOR_CHAR_CONF,
                        ConfigDef.Type.INT,
                        (Object) 44,
                        ConfigDef.Importance.LOW,
                        CSV_SEPARATOR_CHAR_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_SEPARATOR_CHAR_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_QUOTE_CHAR_CONF,
                        ConfigDef.Type.INT,
                        (Object) 34,
                        ConfigDef.Importance.LOW,
                        CSV_QUOTE_CHAR_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_QUOTE_CHAR_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_ESCAPE_CHAR_CONF,
                        ConfigDef.Type.INT,
                        (Object) 92,
                        ConfigDef.Importance.LOW,
                        CSV_ESCAPE_CHAR_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_ESCAPE_CHAR_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_STRICT_QUOTES_CONF,
                        ConfigDef.Type.BOOLEAN,
                        (Object) false,
                        ConfigDef.Importance.LOW,
                        CSV_STRICT_QUOTES_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_STRICT_QUOTES_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_IGNORE_LEADING_WHITESPACE_CONF,
                        ConfigDef.Type.BOOLEAN,
                        (Object) true,
                        ConfigDef.Importance.LOW,
                        CSV_IGNORE_LEADING_WHITESPACE_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_IGNORE_LEADING_WHITESPACE_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_IGNORE_QUOTATIONS_CONF,
                        ConfigDef.Type.BOOLEAN,
                        (Object) false,
                        ConfigDef.Importance.LOW,
                        CSV_IGNORE_QUOTATIONS_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_IGNORE_QUOTATIONS_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_KEEP_CARRIAGE_RETURN_CONF,
                        ConfigDef.Type.BOOLEAN,
                        (Object) false,
                        ConfigDef.Importance.LOW,
                        CSV_KEEP_CARRIAGE_RETURN_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_KEEP_CARRIAGE_RETURN_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_NULL_FIELD_INDICATOR_CONF,
                        ConfigDef.Type.STRING,
                        (Object) CSV_NULL_FIELD_INDICATOR_DEFAULT,
                        (ConfigDef.Validator)
                            Validators.oneOfAnyCase(
                                (String[])
                                    ((String[])
                                        Arrays.stream(
                                            CSVReaderNullFieldIndicator
                                                                       .values())
                                              .map(Enum::name)
                                              .toArray(String[]::new))),
                        ConfigDef.Importance.LOW,
                        CSV_NULL_FIELD_INDICATOR_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_NULL_FIELD_INDICATOR_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_FIRST_ROW_AS_HEADER_CONF,
                        ConfigDef.Type.BOOLEAN,
                        (Object) true,
                        ConfigDef.Importance.MEDIUM,
                        CSV_FIRST_ROW_AS_HEADER_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_FIRST_ROW_AS_HEADER_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_CHARSET_CONF,
                        ConfigDef.Type.STRING,
                        (Object) CSV_CHARSET_DEFAULT,
                        (ConfigDef.Validator)
                            new GenericValidator(
                                (name, value) -> {
                                    if (!(value instanceof String)) {
                                        throw new ConfigException(
                                            "Config expected to be of type String");
                                    }
                                    String charset = (String) value;
                                    try {
                                        Charset.forName(charset);
                                    } catch (IllegalArgumentException e) {
                                        throw new ConfigException(
                                            "No charset was found matching the"
                                                + " configured value",
                                            (Object) e);
                                    }
                                },
                                () -> "One of the valid charsets"),
                        ConfigDef.Importance.LOW,
                        CSV_CHARSET_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.LONG,
                        CSV_CHARSET_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_CASE_SENSITIVE_FIELD_NAMES_CONF,
                        ConfigDef.Type.BOOLEAN,
                        (Object) false,
                        ConfigDef.Importance.LOW,
                        CSV_CASE_SENSITIVE_FIELD_NAMES_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.MEDIUM,
                        CSV_CASE_SENSITIVE_FIELD_NAMES_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)))
                    .define(
                        CSV_USE_RFC_4180_PARSER_CONF,
                        ConfigDef.Type.BOOLEAN,
                        CSV_USE_RFC_4180_PARSER_DEFAULT,
                        ConfigDef.Importance.LOW,
                        CSV_USE_RFC_4180_PARSER_DOC,
                        CSV_GROUP,
                        ++orderIngroup,
                        ConfigDef.Width.SHORT,
                        CSV_USE_RFC_4180_PARSER_DISPLAY,
                        Recommenders.visibleIf(
                            (String) FORMAT_CLASS_CONFIG,
                            StorageSourceConnectorConfig.isInstanceOf(
                                CloudStorageCsvFormat.class)));
        return parentConfig;
    }

    private static Predicate<Object> isInstanceOf(Class expectedClass) {
        return formatClassName -> {
            if (formatClassName == null) {
                return false;
            }
            try {
                Class formatClass = (Class) formatClassName;
                return expectedClass.isAssignableFrom(formatClass);
            } catch (Exception e) {
                log.warn("Failed to check visibility for config", (Throwable) e);
                return false;
            }
        };
    }

    protected static void registerFileMetadataHeadersConfig(ConfigDef configDef) {
        configDef.define(
            FILE_METADATA_HEADERS_ENABLE_CONFIG,
            ConfigDef.Type.BOOLEAN,
            (Object) false,
            ConfigDef.Importance.LOW,
            FILE_METADATA_HEADERS_ENABLE_DOC,
            HEADERS_GROUP,
            1,
            ConfigDef.Width.SHORT,
            FILE_METADATA_HEADERS_ENABLE_DISPLAY,
            Recommenders.visibleIf((String) MODE_CONFIG, IS_GENERIC));
    }

    private static void addStorageConfigs(ConfigDef configDef) {
        int orderInGroup = 0;
        ++orderInGroup;
        configDef
                 .define(
                     MODE_CONFIG,
                     ConfigDef.Type.STRING,
                     (Object) MODE_DEFAULT,
                     Mode.VALIDATOR,
                     ConfigDef.Importance.HIGH,
                     MODE_DOC,
                     STORAGE_GROUP,
                     orderInGroup,
                     ConfigDef.Width.LONG,
                     MODE_DISPLAY,
                     Arrays.asList(
                         TASK_BATCH_SIZE_CONFIG,
                         STARTING_TIMESTAMP_CONFIG,
                         BUCKET_LISTING_MAX_OBJECTS_THRESHOLD_CONFIG,
                         TOPIC_REGEX_LIST_CONFIG,
                         PARTITIONER_CLASS_CONFIG,
                         PARTITION_FIELD_NAME_CONFIG,
                         PATH_FORMAT_CONFIG,
                         PARSE_ERROR_TOPIC_PREFIX_CONFIG),
                     Recommenders.anyOf(
                         (Object[]) new Object[]{Mode.RESTORE_BACKUP, Mode.GENERIC}))
                 .define(
                     STORE_URL_CONFIG,
                     ConfigDef.Type.STRING,
                     (Object) STORE_URL_DEFAULT,
                     ConfigDef.Importance.HIGH,
                     STORE_URL_DOC,
                     STORAGE_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.LONG,
                     STORE_URL_DISPLAY)
                 .define(
                     TOPICS_DIR_CONFIG,
                     ConfigDef.Type.STRING,
                     (Object) TOPICS_DIR_DEFAULT,
                     ConfigDef.Importance.HIGH,
                     TOPICS_DIR_DOC,
                     STORAGE_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.SHORT,
                     TOPICS_DIR_DISPLAY)
                 .define(
                     DIRECTORY_DELIM_CONFIG,
                     ConfigDef.Type.STRING,
                     (Object) DIRECTORY_DELIM_DEFAULT,
                     (ConfigDef.Validator) Validators.nonEmptyString(),
                     ConfigDef.Importance.HIGH,
                     DIRECTORY_DELIM_DOC,
                     STORAGE_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.SHORT,
                     DIRECTORY_DELIM_DISPLAY)
                 .define(
                     BEHAVIOR_ON_ERROR_CONFIG,
                     ConfigDef.Type.STRING,
                     (Object) BEHAVIOR_ON_ERROR_DEFAULT,
                     (ConfigDef.Validator) Validators.oneOf(ErrorBehaviour.class),
                     ConfigDef.Importance.MEDIUM,
                     BEHAVIOR_ON_ERROR_DOC,
                     STORAGE_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.LONG,
                     BEHAVIOR_ON_ERROR_DISPLAY)
                 .define(
                     BYTE_ARRAY_EXTENSION_CONFIG,
                     ConfigDef.Type.STRING,
                     (Object) BYTE_ARRAY_EXTENSION_DEFAULT,
                     (ConfigDef.Validator) Validators.beginsWith((String) "."),
                     ConfigDef.Importance.MEDIUM,
                     BYTE_ARRAY_EXTENSION_DOC,
                     STORAGE_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.LONG,
                     BYTE_ARRAY_EXTENSION_DISPLAY,
                     Recommenders.visibleIf((String) MODE_CONFIG, IS_RESTORE))
                 .define(
                     BYTE_ARRAY_LINE_SEPARATOR_CONFIG,
                     ConfigDef.Type.STRING,
                     (Object) System.lineSeparator(),
                     ConfigDef.Importance.MEDIUM,
                     BYTE_ARRAY_LINE_SEPARATOR_DOC,
                     STORAGE_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.LONG,
                     FORMAT_BYTEARRAY_LINE_SEPARATOR_DISPLAY)
                 .define(
                     JSON_SCHEMA_ENABLE,
                     ConfigDef.Type.BOOLEAN,
                     (Object) false,
                     ConfigDef.Importance.MEDIUM,
                     JSON_SCHEMA_ENABLE_DOC,
                     STORAGE_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.LONG,
                     JSON_SCHEMA_ENABLE_DISPLAY);
    }

    private static void addConnectorConfigs(ConfigDef configDef) {
        int orderInGroup = 0;
        configDef
                 .define(
                     FORMAT_CLASS_CONFIG,
                     ConfigDef.Type.CLASS,
                     ConfigDef.NO_DEFAULT_VALUE,
                     (ConfigDef.Validator) Validators.instanceOf(StorageObjectFormat.class),
                     ConfigDef.Importance.HIGH,
                     FORMAT_CLASS_DOC,
                     CONNECTOR_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.LONG,
                     FORMAT_CLASS_DISPLAY)
                 .define(
                     POLL_INTERVAL_MS_CONFIG,
                     ConfigDef.Type.LONG,
                     (Object) POLL_INTERVAL_MS_DEFAULT,
                     (ConfigDef.Validator)
                         ConfigDef.Range.between((Number) 0, (Number) Long.MAX_VALUE),
                     ConfigDef.Importance.LOW,
                     POLL_INTERVAL_MS_DOC,
                     CONNECTOR_GROUP,
                     orderInGroup++,
                     ConfigDef.Width.LONG,
                     POLL_INTERVAL_MS_DISPLAY)
                 .define(
                     RECORD_BATCH_MAX_SIZE_CONFIG,
                     ConfigDef.Type.INT,
                     (Object) 200,
                     (ConfigDef.Validator)
                         ConfigDef.Range.between((Number) 1, (Number) Integer.MAX_VALUE),
                     ConfigDef.Importance.MEDIUM,
                     RECORD_BATCH_MAX_SIZE_DOC,
                     CONNECTOR_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.SHORT,
                     RECORD_BATCH_MAX_SIZE_DISPLAY)
                 .define(
                     SCHEMA_CACHE_SIZE_CONFIG,
                     ConfigDef.Type.INT,
                     (Object) 50,
                     (ConfigDef.Validator)
                         ConfigDef.Range.between((Number) 1, (Number) Integer.MAX_VALUE),
                     ConfigDef.Importance.LOW,
                     SCHEMA_CACHE_SIZE_DOC,
                     CONNECTOR_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.SHORT,
                     SCHEMA_CACHE_SIZE_DISPLAY);
    }

    private static void addPartitionerConfigs(ConfigDef configDef) {
        int orderInGroup = 0;
        ++orderInGroup;
        configDef
                 .define(
                     PARTITIONER_CLASS_CONFIG,
                     ConfigDef.Type.CLASS,
                     PARTIONER_CLASS_DEFAULT,
                     ConfigDef.Importance.HIGH,
                     PARTITIONER_CLASS_DOC,
                     PARTITIONER_GROUP,
                     orderInGroup,
                     ConfigDef.Width.LONG,
                     PARTITIONER_CLASS_DISPLAY,
                     Recommenders.visibleIf(
                         (String) MODE_CONFIG,
                         IS_RESTORE,
                         (ConfigDef.Recommender)
                             Recommenders.anyOf(
                                 (Object[])
                                     new Object[]{
                                         DefaultPartitioner.class,
                                         FieldPartitioner.class,
                                         TimeBasedPartitioner.class,
                                         DailyPartitioner.class,
                                         HourlyPartitioner.class
                                     })))
                 .define(
                     PARTITION_FIELD_NAME_CONFIG,
                     ConfigDef.Type.LIST,
                     (Object) "",
                     ConfigDef.Importance.MEDIUM,
                     PARTITION_FIELD_NAME_DOC,
                     PARTITIONER_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.LONG,
                     PARTITION_FIELD_NAME_DISPLAY,
                     Recommenders.visibleIf((String) MODE_CONFIG, IS_RESTORE))
                 .define(
                     PATH_FORMAT_CONFIG,
                     ConfigDef.Type.STRING,
                     (Object) "",
                     ConfigDef.Importance.MEDIUM,
                     PATH_FORMAT_DOC,
                     PARTITIONER_GROUP,
                     ++orderInGroup,
                     ConfigDef.Width.LONG,
                     PATH_FORMAT_DISPLAY,
                     Recommenders.visibleIf((String) MODE_CONFIG, IS_RESTORE));
    }

    private static void addTopicRegexConfig(ConfigDef configDef) {
        int orderInGroup = 0;
        configDef.define(
            TOPIC_REGEX_LIST_CONFIG,
            ConfigDef.Type.LIST,
            Collections.emptyList(),
            (ConfigDef.Validator)
                new GenericValidator(
                    (name, value) -> {
                        ConfigException ce = null;
                        try {
                            for (Object entry : (List) value) {
                                String[] pair = ((String) entry).split(":");
                                Topic.validate((String) pair[0]);
                                if (pair.length != 2) {
                                    ce =
                                        new ConfigException(
                                            name,
                                            value,
                                            "Entry"
                                                + entry
                                                + " not a valid pair");
                                }
                                String regex = pair[1];
                                Pattern.compile((String) regex);
                            }
                        } catch (InvalidTopicException e) {
                            ce =
                                ce == null
                                    ? new ConfigException(
                                    name, value, "Invalid Kafka topic")
                                    : ce;
                            ce.initCause((Throwable) e);
                        } catch (PatternSyntaxException e) {
                            ce =
                                ce == null
                                    ? new ConfigException(
                                    name,
                                    value,
                                    "Invalid object path regex")
                                    : ce;
                        } catch (Throwable t) {
                            ConfigException configException =
                                ce =
                                    ce == null
                                        ? new ConfigException(
                                        name, value, "Invalid list")
                                        : ce;
                        }
                        if (ce != null) {
                            throw ce;
                        }
                    },
                    () ->
                        "A list of pairs in the form <kafka topic1>:<regex1>,"
                            + " <kafka topic2>:<regex2>, ..."),
            ConfigDef.Importance.HIGH,
            TOPIC_REGEX_LIST_DOC,
            TOPIC_REGEX_GROUP,
            ++orderInGroup,
            ConfigDef.Width.LONG,
            TOPIC_REGEX_LIST_DISPLAY,
            Recommenders.visibleIf((String) MODE_CONFIG, IS_GENERIC));
    }

    public Mode mode() {
        return Mode.of(this.getString(MODE_CONFIG));
    }

    public String getByteArrayExtension() {
        return this.getString(BYTE_ARRAY_EXTENSION_CONFIG);
    }

    public String getByteArrayLineSeparator() {
        if (this.originalsStrings().containsKey(BYTE_ARRAY_LINE_SEPARATOR_CONFIG)) {
            return (String) this.originalsStrings().get(BYTE_ARRAY_LINE_SEPARATOR_CONFIG);
        }
        return FORMAT_BYTEARRAY_LINE_SEPARATOR_DEFAULT;
    }

    public boolean isJsonSchemaEmbedded() {
        return this.getBoolean(JSON_SCHEMA_ENABLE);
    }

    public boolean fileMetadataHeadersEnabled() {
        return false;
    }

    public boolean fileCreationTimeHeaderSupported() {
        return true;
    }

    public String getDirectoryDelimiter() {
        return this.getString(DIRECTORY_DELIM_CONFIG);
    }

    public ErrorHandler getErrorHandler() {
        return this.errorHandler;
    }

    public String getExtension() {
        return this.getInstantiatedStorageObjectFormat().getExtension();
    }

    public List<String> getFieldNameList() {
        return this.getList(PARTITION_FIELD_NAME_CONFIG);
    }

    public StorageObjectFormat getInstantiatedStorageObjectFormat() {
        try {
            Class<?> formatClass = this.getStorageObjectFormatClass();
            return (StorageObjectFormat)
                formatClass
                           .getConstructor(StorageSourceConnectorConfig.class)
                           .newInstance(new Object[]{this});
        } catch (IllegalAccessException
            | InstantiationException
            | NoSuchMethodException
            | InvocationTargetException e) {
            throw new ConnectException("Failed to instantiate StorageObjectFormat class ");
        }
    }

    public Partitioner getPartitioner(SourceStorage sourceStorage) {
        try {
            Class partitionerClass = this.getClass(PARTITIONER_CLASS_CONFIG);
            return (Partitioner)
                partitionerClass
                                .getConstructor(StorageSourceConnectorConfig.class, SourceStorage.class)
                                .newInstance(new Object[]{this, sourceStorage});
        } catch (Exception e) {
            throw new ConfigException(
                "Failed to instantiate partitioner " + this.getClass(PARTITIONER_CLASS_CONFIG),
                (Object) e);
        }
    }

    public String getPathFormat() {
        return this.pathFormat;
    }

    public int taskId() {
        return this.taskId;
    }

    public static String generateFullTaskId(String connectorName, int taskId) {
        return String.join((CharSequence) "-", connectorName, String.valueOf(taskId));
    }

    public void setPathFormat(String pathFormat) {
        this.pathFormat = pathFormat;
    }

    public Long getPollInterval() {
        return this.getLong(POLL_INTERVAL_MS_CONFIG);
    }

    public int getRecordBatchMaxSize() {
        return this.getInt(RECORD_BATCH_MAX_SIZE_CONFIG);
    }

    public int getSchemaCacheSize() {
        return this.getInt(SCHEMA_CACHE_SIZE_CONFIG);
    }

    public Class<?> getStorageObjectFormatClass() {
        return this.getClass(FORMAT_CLASS_CONFIG);
    }

    public String getStoreUrl() {
        return this.getString(STORE_URL_CONFIG);
    }

    public Collection<String> getTopicRegexList() {
        return this.getList(TOPIC_REGEX_LIST_CONFIG);
    }

    public int getTaskBatchSize() {
        return this.getInt(TASK_BATCH_SIZE_CONFIG);
    }

    public long getStartingTimestamp() {
        return this.getLong(STARTING_TIMESTAMP_CONFIG);
    }

    public int getBucketScanExecutorThread() {
        return this.getInt(BUCKET_SCAN_EXECUTOR_THREADS);
    }

    public boolean isBucketScanParallelEnabled() {
        return true;
    }

    public String getConnectorVersion() {
        return this.connectorVersion;
    }

    public void setConnectorVersion(String connectorVersion) {
        this.connectorVersion = connectorVersion;
    }

    public int getBucketListingMaxObjectsThreshold() {
        return this.getInt(BUCKET_LISTING_MAX_OBJECTS_THRESHOLD_CONFIG);
    }

    public String getTopicsDir() {
        if (this.getString(TOPICS_DIR_CONFIG).isEmpty()) {
            return "";
        }
        return this.getString(TOPICS_DIR_CONFIG).endsWith(this.getString(DIRECTORY_DELIM_CONFIG))
            ? this.getString(TOPICS_DIR_CONFIG)
            : this.getString(TOPICS_DIR_CONFIG) + this.getString(DIRECTORY_DELIM_CONFIG);
    }

    public String getParseErrorTopicPrefix() {
        return this.getString(PARSE_ERROR_TOPIC_PREFIX_CONFIG);
    }

    public Schema getValueSchema() {
        return this.valueSchema;
    }

    public int getSkipLines() {
        return this.getInt(CSV_SKIP_LINES_CONF);
    }

    public char getCsvSeparator() {
        return this.getCharFromInt(CSV_SEPARATOR_CHAR_CONF);
    }

    public char getCsvQuoteChar() {
        return this.getCharFromInt(CSV_QUOTE_CHAR_CONF);
    }

    public char getCsvEscapeChar() {
        return this.getCharFromInt(CSV_ESCAPE_CHAR_CONF);
    }

    public boolean isStrictQuotes() {
        return this.getBoolean(CSV_STRICT_QUOTES_CONF);
    }

    public boolean shouldIgnoreLeadingWhitespaces() {
        return this.getBoolean(CSV_IGNORE_LEADING_WHITESPACE_CONF);
    }

    public boolean shouldIgnoreQuotations() {
        return this.getBoolean(CSV_IGNORE_QUOTATIONS_CONF);
    }

    public boolean shouldKeepCarriageReturn() {
        return this.getBoolean(CSV_KEEP_CARRIAGE_RETURN_CONF);
    }

    public CSVReaderNullFieldIndicator getCsvNullFieldIndicator() {
        return CSVReaderNullFieldIndicator.valueOf(
            (String) this.getString(CSV_NULL_FIELD_INDICATOR_CONF));
    }

    public boolean getFirstRowAsHeader() {
        return this.getBoolean(CSV_FIRST_ROW_AS_HEADER_CONF);
    }

    public Charset getCharset() {
        return Charset.forName(this.getString(CSV_CHARSET_CONF));
    }

    public boolean isCaseSensitiveFieldNames() {
        return this.getBoolean(CSV_CASE_SENSITIVE_FIELD_NAMES_CONF);
    }

    public boolean useRfc4180Parser() {
        return this.getBoolean(CSV_USE_RFC_4180_PARSER_CONF);
    }

    final char getCharFromInt(String key) {
        int intValue = this.getInt(key);
        return (char) intValue;
    }

    private void configureErrorHandler() {
        String behavior = this.getString(BEHAVIOR_ON_ERROR_CONFIG);
        this.errorHandler =
            BEHAVIOR_ON_ERROR_DEFAULT.equalsIgnoreCase(behavior)
                ? new ReThrowErrorHandler()
                : (behavior.equalsIgnoreCase("LOG")
                ? new LogAndContinueErrorHandler()
                : new IgnoreErrorHandler());
    }

    public static Schema readSchema(String schema) {
        if (!Strings.isNullOrEmpty((String) schema)) {
            try {
                return (Schema) MAPPER.readValue(schema, Schema.class);
            } catch (IOException e) {
                log.error("Could not parse schema: '" + schema + "'", (Throwable) e);
                throw new ConfigException("Could not parse schema: '" + schema + "'");
            }
        }
        return null;
    }

    public static void main(String[] args) {
        System.out.println(StorageSourceConnectorConfig.config().toEnrichedRst());
    }

    public static enum Mode {
        GENERIC,
        RESTORE_BACKUP;

        public static final ConfigDef.Validator VALIDATOR;

        public static Mode of(String value) {
            return Arrays.stream(Mode.values())
                         .filter(m -> m.name().equalsIgnoreCase(value))
                         .findFirst()
                         .orElseThrow(() -> new IllegalArgumentException("Invalid mode " + value));
        }

        static {
            VALIDATOR =
                ConfigDef.LambdaValidator.with(
                    (name, value) -> {
                        try {
                            if (Arrays.stream(Mode.values())
                                      .anyMatch(
                                          m ->
                                              m.name()
                                               .equalsIgnoreCase(
                                                   (String) value))) {
                                return;
                            }
                        } catch (Exception exception) {
                            // empty catch block
                        }
                        throw new ConfigException(name, value, "Invalid mode");
                    },
                    () -> Arrays.toString(Mode.values()));
        }
    }

    public static class GenericValidator implements ConfigDef.Validator {
        BiConsumer<String, Object> ensureValid;
        Supplier<String> toStringFunction;

        public GenericValidator(
            BiConsumer<String, Object> ensureValid, Supplier<String> toStringFunction) {
            this.ensureValid = ensureValid;
            this.toStringFunction = toStringFunction;
        }

        public void ensureValid(String name, Object value) {
            this.ensureValid.accept(name, value);
        }

        public String toString() {
            return this.toStringFunction.get();
        }
    }

    public static enum ErrorBehaviour {
        FAIL("Stops the connector when an error occurs while processiong records.\n"),
        IGNORE(
            "Continues to process next set of records when error occurs while processiong"
                + " records.\n"),
        LOG(
            "Logs the error message when error occurs while processiong records and continues"
                + " to process next set of records, available in Connect logs.");

        private String desc;

        private ErrorBehaviour(String desc) {
            this.desc = desc;
        }

        public String getDesc() {
            return this.desc;
        }
    }
}

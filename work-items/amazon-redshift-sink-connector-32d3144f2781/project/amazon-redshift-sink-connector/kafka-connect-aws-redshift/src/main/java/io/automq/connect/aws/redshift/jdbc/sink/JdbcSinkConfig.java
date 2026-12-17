package io.automq.connect.aws.redshift.jdbc.sink;

import io.automq.connect.aws.redshift.jdbc.source.JdbcSourceConnectorConfig;
import io.automq.connect.aws.redshift.jdbc.util.ConfigUtils;
import io.automq.connect.aws.redshift.jdbc.util.DatabaseDialectRecommender;
import io.automq.connect.aws.redshift.jdbc.util.DateCalendarSystem;
import io.automq.connect.aws.redshift.jdbc.util.DeleteEnabledRecommender;
import io.automq.connect.aws.redshift.jdbc.util.EnumRecommender;
import io.automq.connect.aws.redshift.jdbc.util.JdbcCredentialsProvider;
import io.automq.connect.aws.redshift.jdbc.util.JdbcCredentialsProviderValidator;
import io.automq.connect.aws.redshift.jdbc.util.PrimaryKeyModeRecommender;
import io.automq.connect.aws.redshift.jdbc.util.QuoteMethod;
import io.automq.connect.aws.redshift.jdbc.util.StringUtils;
import io.automq.connect.aws.redshift.jdbc.util.TableType;
import io.automq.connect.aws.redshift.jdbc.util.TimeZoneValidator;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.NonEmptyString;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.ValidString;
import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;

import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class JdbcSinkConfig extends AbstractConfig {
    public static final List<String> DEFAULT_KAFKA_PK_NAMES =
        Collections.unmodifiableList(
            Arrays.asList("__connect_topic", "__connect_partition", "__connect_offset"));
    public static final String CONNECTION_URL = "connection.url";
    private static final String CONNECTION_URL_DOC =
        "JDBC connection URL.\n"
            + "For example: ``jdbc:oracle:thin:@localhost:1521:orclpdb1``,"
            + " ``jdbc:mysql://localhost/db_name``,"
            + " ``jdbc:sqlserver://localhost;instance=SQLEXPRESS;databaseName=db_name``";
    private static final String CONNECTION_URL_DISPLAY = "JDBC URL";
    public static final String CONNECTION_USER = "connection.user";
    private static final String CONNECTION_USER_DOC = "JDBC connection user.";
    private static final String CONNECTION_USER_DISPLAY = "JDBC User";
    public static final String CONNECTION_PASSWORD = "connection.password";
    private static final String CONNECTION_PASSWORD_DOC = "JDBC connection password.";
    private static final String CONNECTION_PASSWORD_DISPLAY = "JDBC Password";
    public static final String CONNECTION_ATTEMPTS = "connection.attempts";
    private static final String CONNECTION_ATTEMPTS_DOC =
        "Maximum number of attempts to retrieve a valid JDBC connection. Must be a positive"
            + " integer.";
    private static final String CONNECTION_ATTEMPTS_DISPLAY = "JDBC connection attempts";
    public static final int CONNECTION_ATTEMPTS_DEFAULT = 3;
    public static final String CONNECTION_BACKOFF = "connection.backoff.ms";
    private static final String CONNECTION_BACKOFF_DOC =
        "Backoff time in milliseconds between connection attempts.";
    private static final String CONNECTION_BACKOFF_DISPLAY =
        "JDBC connection backoff in milliseconds";
    public static final long CONNECTION_BACKOFF_DEFAULT = 10000L;
    public static final String DATE_CALENDAR_SYSTEM_CONFIG = "date.calendar.system";
    private static final String DATE_CALENDAR_SYSTEM_DOC =
        "Conversion of time since epoch value in kafka topic record to DATE or TIMESTAMP"
            + " depends on the calendar used to interpret it. If LEGACY is used, it will use"
            + " the hybrid Gregorian/Julian calendar which was the default in the older java"
            + " date time APIs. However, if 'PROLEPTIC_GREGORIAN' is used, then it will use the"
            + " proleptic gregorian calendar which extends the Gregorian rules backward"
            + " indefinitely and does not apply the 1582 cutover. This matches the behavior of"
            + " modern Java date/time APIs (java.time). This is defaulted to LEGACY for"
            + " backward compatibility. The ideal setting for this depends on whether the"
            + " values in source topic were populated using old or new java date time APIs."
            + " Changing this configuration on an existing connector might lead to a drift in"
            + " the DATE/TIMESTAMP column's values populated in the sink database.";
    public static final String DATE_CALENDAR_SYSTEM_DEFAULT = DateCalendarSystem.LEGACY.toString();
    private static final String DATE_CALENDAR_SYSTEM_DISPLAY = "Date Calendar System";
    public static final String TABLE_NAME_FORMAT = "table.name.format";
    private static final String TABLE_NAME_FORMAT_DEFAULT = "${topic}";
    private static final String TABLE_NAME_FORMAT_DOC =
        "A format string for the destination table name, which may contain '${topic}' as a"
            + " placeholder for the originating topic name.\n"
            + "For example, ``kafka_${topic}`` for the topic 'orders' will map to the table"
            + " name 'kafka_orders'.";
    private static final String TABLE_NAME_FORMAT_DISPLAY = "Table Name Format";
    public static final String MAX_RETRIES = "max.retries";
    private static final int MAX_RETRIES_DEFAULT = 10;
    private static final String MAX_RETRIES_DOC =
        "The maximum number of times to retry on errors before failing the task.";
    private static final String MAX_RETRIES_DISPLAY = "Maximum Retries";
    public static final String RETRY_BACKOFF_MS = "retry.backoff.ms";
    private static final int RETRY_BACKOFF_MS_DEFAULT = 3000;
    private static final String RETRY_BACKOFF_MS_DOC =
        "The time in milliseconds to wait following an error before a retry attempt is made.";
    private static final String RETRY_BACKOFF_MS_DISPLAY = "Retry Backoff (millis)";
    public static final String BATCH_SIZE = "batch.size";
    private static final int BATCH_SIZE_DEFAULT = 3000;
    private static final String BATCH_SIZE_DOC =
        "Specifies how many records to attempt to batch together for insertion into the"
            + " destination table, when possible.";
    private static final String BATCH_SIZE_DISPLAY = "Batch Size";
    public static final String DELETE_ENABLED = "delete.enabled";
    private static final String DELETE_ENABLED_DEFAULT = "false";
    private static final String DELETE_ENABLED_DOC =
        "Whether to treat ``null`` record values as deletes. Requires ``pk.mode`` to be"
            + " ``record_key``.";
    private static final String DELETE_ENABLED_DISPLAY = "Enable deletes";
    public static final String REPLACE_NULL_WITH_DEFAULT = "replace.null.with.default";
    private static final String REPLACE_NULL_WITH_DEFAULT_DEFAULT = "true";
    private static final String REPLACE_NULL_WITH_DEFAULT_DOC =
        "Whether to replace ``null`` value with default value";
    private static final String REPLACE_NULL_WITH_DEFAULT_DISPLAY =
        "Replace null value with default value";
    public static final String AUTO_CREATE = "auto.create";
    private static final String AUTO_CREATE_DEFAULT = "false";
    private static final String AUTO_CREATE_DOC =
        "Whether to automatically create the destination table based on record schema if it is"
            + " found to be missing by issuing ``CREATE``.";
    private static final String AUTO_CREATE_DISPLAY = "Auto-Create";
    public static final String AUTO_EVOLVE = "auto.evolve";
    private static final String AUTO_EVOLVE_DEFAULT = "false";
    private static final String AUTO_EVOLVE_DOC =
        "Whether to automatically add columns in the table schema when found to be missing"
            + " relative to the record schema by issuing ``ALTER``.";
    private static final String AUTO_EVOLVE_DISPLAY = "Auto-Evolve";
    public static final String INSERT_MODE = "insert.mode";
    private static final String INSERT_MODE_DEFAULT = "insert";
    private static final String INSERT_MODE_DOC =
        "The insertion mode to use. Supported modes are:\n"
            + "``insert``\n"
            + "    Use standard SQL ``INSERT`` statements.\n"
            + "``upsert``\n"
            + "    Use the appropriate upsert semantics for the target database if it is"
            + " supported by the connector, e.g. ``INSERT OR IGNORE``.\n"
            + "``update``\n"
            + "    Use the appropriate update semantics for the target database if it is"
            + " supported by the connector, e.g. ``UPDATE``.";
    private static final String INSERT_MODE_DISPLAY = "Insert Mode";
    public static final String PK_FIELDS = "pk.fields";
    private static final String PK_FIELDS_DEFAULT = "";
    private static final String PK_FIELDS_DOC =
        "List of comma-separated primary key field names. The runtime interpretation of this"
            + " config depends on the ``pk.mode``:\n"
            + "``none``\n"
            + "    Ignored as no fields are used as primary key in this mode.\n"
            + "``kafka``\n"
            + "    Must be a trio representing the Kafka coordinates, defaults to ``"
            + StringUtils.join(DEFAULT_KAFKA_PK_NAMES, ",")
            + "`` if empty.\n"
            + "``record_key``\n"
            + "    If empty, all fields from the key struct will be used, otherwise used to"
            + " extract the desired fields - for primitive key only a single field name"
            + " must be configured.\n"
            + "``record_value``\n"
            + "    If empty, all fields from the value struct will be used, otherwise used"
            + " to extract the desired fields.";
    private static final String PK_FIELDS_DISPLAY = "Primary Key Fields";
    public static final String PK_MODE = "pk.mode";
    private static final String PK_MODE_DEFAULT = "none";
    private static final String PK_MODE_DOC =
        "The primary key mode, also refer to ``pk.fields`` documentation for interplay."
            + " Supported modes are:\n"
            + "``none``\n"
            + "    No keys utilized.\n"
            + "``kafka``\n"
            + "    Kafka coordinates are used as the PK.\n"
            + "``record_key``\n"
            + "    Field(s) from the record key are used, which may be a primitive or a"
            + " struct.\n"
            + "``record_value``\n"
            + "    Field(s) from the record value are used, which must be a struct.";
    private static final String PK_MODE_DISPLAY = "Primary Key Mode";
    public static final String FIELDS_WHITELIST = "fields.whitelist";
    private static final String FIELDS_WHITELIST_DEFAULT = "";
    private static final String FIELDS_WHITELIST_DOC =
        "List of comma-separated record value field names. If empty, all fields from the record"
            + " value are utilized, otherwise used to filter to the desired fields.\n"
            + "Note that ``pk.fields`` is applied independently in the context of which"
            + " field(s) form the primary key columns in the destination database, while this"
            + " configuration is applicable for the other columns.";
    private static final String FIELDS_WHITELIST_DISPLAY = "Fields Whitelist";
    private static final Range NON_NEGATIVE_INT_VALIDATOR = Range.atLeast(0);
    private static final String CONNECTION_GROUP = "Connection";
    private static final String WRITES_GROUP = "Writes";
    private static final String DATAMAPPING_GROUP = "Data Mapping";
    private static final String DDL_GROUP = "DDL Support";
    private static final String DML_GROUP = "DML Support";
    private static final String RETRIES_GROUP = "Retries";
    public static final String DIALECT_NAME_CONFIG = "dialect.name";
    private static final String DIALECT_NAME_DISPLAY = "Database Dialect";
    public static final String DIALECT_NAME_DEFAULT = "";
    private static final String DIALECT_NAME_DOC =
        "The name of the database dialect that should be used for this connector. By default"
            + " this is empty, and the connector automatically determines the dialect based"
            + " upon the JDBC connection URL. Use this if you want to override that behavior"
            + " and use a specific dialect. All properly-packaged dialects in the JDBC"
            + " connector plugin can be used.";
    public static final String DB_TIMEZONE_CONFIG = "db.timezone";
    public static final String DB_TIMEZONE_DEFAULT = "UTC";
    private static final String DB_TIMEZONE_CONFIG_DOC =
        "Name of the JDBC timezone that should be used in the connector when inserting"
            + " time-based values. Defaults to UTC.";
    private static final String DB_TIMEZONE_CONFIG_DISPLAY = "DB Time Zone";
    public static final String DATE_TIMEZONE_CONFIG = "date.timezone";
    public static final String DATE_TIMEZONE_DEFAULT =
        JdbcSinkConfig.DateTimezone.DB_TIMEZONE.toString();
    private static final String DATE_TIMEZONE_CONFIG_DISPLAY = "Time Zone used for Date";
    private static final String DATE_TIMEZONE_CONFIG_DOC =
        "Name of the JDBC timezone that should be used in the connector when inserting DATE"
            + " type values. Defaults to DB_TIMEZONE that uses the timezone set for db.timzeone"
            + " configuration (to maintain backward compatibility). It is recommended to set"
            + " this to UTC to avoid conversion for DATE type values.";
    public static final String TIMESTAMP_PRECISION_MODE_CONFIG = "timestamp.precision.mode";
    public static final String TIMESTAMP_PRECISION_MODE_DEFAULT =
        JdbcSinkConfig.TimestampPrecisionMode.MICROSECONDS.toString();
    private static final String TIMESTAMP_PRECISION_MODE_CONFIG_DISPLAY =
        "Sink Timestamp Precision mode";
    private static final String TIMESTAMP_PRECISION_MODE_CONFIG_DOC =
        "Convert the Timestamp with precision. If set to microseconds, the timestamp will be"
            + " converted to microsecond precision. If set to nanoseconds the timestamp will be"
            + " converted to nanoseconds precision.";
    public static final String TIMESTAMP_FIELDS_LIST = "timestamp.fields.list";
    private static final String TIMESTAMP_FIELDS_LIST_DEFAULT = "";
    private static final String TIMESTAMP_FIELDS_LIST_DOC =
        "List of comma-separated record value timestamp field names that should be converted to"
            + " timestamps. These fields will be converted based on precision mode specified in"
            + " timestamp.precision.mode(microseconds or nanoseconds). The timestamp fields"
            + " included here should be Long or String type and nested fields are not"
            + " supported.";
    private static final String TIMESTAMP_FIELDS_LIST_DISPLAY = "Timestamp Fields Whitelist";
    public static final String QUOTE_SQL_IDENTIFIERS_CONFIG = "quote.sql.identifiers";
    public static final String QUOTE_SQL_IDENTIFIERS_DEFAULT =
        JdbcSourceConnectorConfig.QUOTE_SQL_IDENTIFIERS_DEFAULT;
    public static final String QUOTE_SQL_IDENTIFIERS_DOC =
        "When to quote table names, column names, and other identifiers in SQL statements. For"
            + " backward compatibility, the default is ``always``. Identifiers containing"
            + " control characters are always rejected. With ``never``, identifiers also may"
            + " not contain ``;``, SQL comment sequences (including ``#`` on MySQL and"
            + " MariaDB), whitespace, quote characters, parentheses, or commas, since they"
            + " cannot be used unquoted.";
    private static final String QUOTE_SQL_IDENTIFIERS_DISPLAY = "Quote Identifiers";
    public static final String TABLE_TYPES_CONFIG = "table.types";
    private static final String TABLE_TYPES_DISPLAY = "Table Types";
    public static final String TABLE_TYPES_DEFAULT = TableType.TABLE.toString();
    private static final String TABLE_TYPES_DOC =
        "The comma-separated types of database tables to which the sink connector can write. By"
            + " default this is ``"
            + TableType.TABLE
            + "``, but any combination of ``"
            + TableType.TABLE
            + "``, ``"
            + TableType.PARTITIONED_TABLE
            + "`` and ``"
            + TableType.VIEW
            + "`` is allowed. Not all databases support writing to views, and when they do"
            + " the sink connector will fail if the view definition does not match the"
            + " records' schemas (regardless of ``auto.evolve``).";
    public static final String TRIM_SENSITIVE_LOG_ENABLED = "trim.sensitive.log";
    private static final String TRIM_SENSITIVE_LOG_ENABLED_DEFAULT = "false";
    private static final EnumRecommender QUOTE_METHOD_RECOMMENDER =
        EnumRecommender.in(QuoteMethod.values());
    private static final EnumRecommender DATE_TIMEZONE_RECOMMENDER =
        EnumRecommender.in(JdbcSinkConfig.DateTimezone.values());
    private static final EnumRecommender TIMESTAMP_PRECISION_MODE_RECOMMENDER =
        EnumRecommender.in(JdbcSinkConfig.TimestampPrecisionMode.values());
    private static final EnumRecommender TABLE_TYPES_RECOMMENDER =
        EnumRecommender.in(TableType.values());
    public static final String MSSQL_USE_MERGE_HOLDLOCK = "mssql.use.merge.holdlock";
    private static final String MSSQL_USE_MERGE_HOLDLOCK_DEFAULT = "true";
    private static final String MSSQL_USE_MERGE_HOLDLOCK_DOC =
        "Whether to use HOLDLOCK when performing a MERGE INTO upsert statement. Note that it is"
            + " only applicable to SQL Server.";
    private static final String MSSQL_USE_MERGE_HOLDLOCK_DISPLAY =
        "SQL Server - Use HOLDLOCK in MERGE";
    public static final String CREDENTIALS_PROVIDER_CONFIG_PREFIX = "jdbc.credentials.provider.";
    public static final String CREDENTIALS_PROVIDER_CLASS_CONFIG =
        "jdbc.credentials.provider.class";
    public static final Class<? extends JdbcCredentialsProvider>
        CREDENTIALS_PROVIDER_CLASS_DEFAULT =
            JdbcSourceConnectorConfig.CREDENTIALS_PROVIDER_CLASS_DEFAULT;
    public static final String CREDENTIALS_PROVIDER_CLASS_DISPLAY =
        "JDBC Credentials Provider Class";
    public static final String CREDENTIALS_PROVIDER_CLASS_DOC =
        JdbcSourceConnectorConfig.CREDENTIALS_PROVIDER_CLASS_DOC;
    public static final ConfigDef CONFIG_DEF =
        new ConfigDef()
            .define(
                "connection.url",
                Type.STRING,
                ConfigDef.NO_DEFAULT_VALUE,
                Importance.HIGH,
                CONNECTION_URL_DOC,
                "Connection",
                1,
                Width.LONG,
                "JDBC URL")
            .define(
                "connection.user",
                Type.STRING,
                null,
                Importance.HIGH,
                "JDBC connection user.",
                "Connection",
                2,
                Width.MEDIUM,
                "JDBC User")
            .define(
                "connection.password",
                Type.PASSWORD,
                null,
                Importance.HIGH,
                "JDBC connection password.",
                "Connection",
                3,
                Width.MEDIUM,
                "JDBC Password")
            .define(
                "jdbc.credentials.provider.class",
                Type.CLASS,
                CREDENTIALS_PROVIDER_CLASS_DEFAULT,
                new JdbcCredentialsProviderValidator(),
                Importance.LOW,
                CREDENTIALS_PROVIDER_CLASS_DOC,
                "Connection",
                4,
                Width.LONG,
                "JDBC Credentials Provider Class")
            .define(
                "dialect.name",
                Type.STRING,
                "",
                DatabaseDialectRecommender.INSTANCE,
                Importance.LOW,
                DIALECT_NAME_DOC,
                "Connection",
                5,
                Width.LONG,
                "Database Dialect",
                DatabaseDialectRecommender.INSTANCE)
            .define(
                "connection.attempts",
                Type.INT,
                3,
                Range.atLeast(1),
                Importance.LOW,
                CONNECTION_ATTEMPTS_DOC,
                "Connection",
                6,
                Width.SHORT,
                "JDBC connection attempts")
            .define(
                "connection.backoff.ms",
                Type.LONG,
                10000L,
                Importance.LOW,
                CONNECTION_BACKOFF_DOC,
                "Connection",
                7,
                Width.SHORT,
                "JDBC connection backoff in milliseconds")
            .define(
                "insert.mode",
                Type.STRING,
                "insert",
                JdbcSinkConfig.EnumValidator.in(JdbcSinkConfig.InsertMode.values()),
                Importance.HIGH,
                INSERT_MODE_DOC,
                "Writes",
                1,
                Width.MEDIUM,
                "Insert Mode")
            .define(
                "batch.size",
                Type.INT,
                3000,
                NON_NEGATIVE_INT_VALIDATOR,
                Importance.MEDIUM,
                BATCH_SIZE_DOC,
                "Writes",
                2,
                Width.SHORT,
                "Batch Size")
            .define(
                "delete.enabled",
                Type.BOOLEAN,
                "false",
                Importance.MEDIUM,
                DELETE_ENABLED_DOC,
                "Writes",
                3,
                Width.SHORT,
                "Enable deletes",
                DeleteEnabledRecommender.INSTANCE)
            .define(
                "table.types",
                Type.LIST,
                TABLE_TYPES_DEFAULT,
                TABLE_TYPES_RECOMMENDER,
                Importance.LOW,
                TABLE_TYPES_DOC,
                "Writes",
                4,
                Width.MEDIUM,
                "Table Types")
            .define(
                "replace.null.with.default",
                Type.BOOLEAN,
                "true",
                Importance.LOW,
                REPLACE_NULL_WITH_DEFAULT_DOC,
                "Writes",
                5,
                Width.MEDIUM,
                "Replace null value with default value")
            .define(
                "table.name.format",
                Type.STRING,
                "${topic}",
                new NonEmptyString(),
                Importance.MEDIUM,
                TABLE_NAME_FORMAT_DOC,
                "Data Mapping",
                1,
                Width.LONG,
                "Table Name Format")
            .define(
                "pk.mode",
                Type.STRING,
                "none",
                JdbcSinkConfig.EnumValidator.in(JdbcSinkConfig.PrimaryKeyMode.values()),
                Importance.HIGH,
                PK_MODE_DOC,
                "Data Mapping",
                2,
                Width.MEDIUM,
                "Primary Key Mode",
                PrimaryKeyModeRecommender.INSTANCE)
            .define(
                "pk.fields",
                Type.LIST,
                "",
                Importance.MEDIUM,
                PK_FIELDS_DOC,
                "Data Mapping",
                3,
                Width.LONG,
                "Primary Key Fields")
            .define(
                "fields.whitelist",
                Type.LIST,
                "",
                Importance.MEDIUM,
                FIELDS_WHITELIST_DOC,
                "Data Mapping",
                4,
                Width.LONG,
                "Fields Whitelist")
            .define(
                "db.timezone",
                Type.STRING,
                "UTC",
                TimeZoneValidator.INSTANCE,
                Importance.MEDIUM,
                DB_TIMEZONE_CONFIG_DOC,
                "Data Mapping",
                5,
                Width.MEDIUM,
                "DB Time Zone")
            .define(
                "date.timezone",
                Type.STRING,
                DATE_TIMEZONE_DEFAULT,
                JdbcSinkConfig.EnumValidator.in(JdbcSinkConfig.DateTimezone.values()),
                Importance.LOW,
                DATE_TIMEZONE_CONFIG_DOC,
                "Data Mapping",
                6,
                Width.MEDIUM,
                "Time Zone used for Date",
                DATE_TIMEZONE_RECOMMENDER)
            .define(
                "timestamp.fields.list",
                Type.LIST,
                "",
                Importance.MEDIUM,
                TIMESTAMP_FIELDS_LIST_DOC,
                "Data Mapping",
                7,
                Width.MEDIUM,
                "Timestamp Fields Whitelist")
            .define(
                "timestamp.precision.mode",
                Type.STRING,
                TIMESTAMP_PRECISION_MODE_DEFAULT,
                JdbcSinkConfig.EnumValidator.in(
                    JdbcSinkConfig.TimestampPrecisionMode.values()),
                Importance.LOW,
                TIMESTAMP_PRECISION_MODE_CONFIG_DOC,
                "Data Mapping",
                8,
                Width.MEDIUM,
                "Sink Timestamp Precision mode",
                TIMESTAMP_PRECISION_MODE_RECOMMENDER)
            .define(
                "date.calendar.system",
                Type.STRING,
                DATE_CALENDAR_SYSTEM_DEFAULT,
                ValidString.in(DateCalendarSystem.getValidConfigValues()),
                Importance.LOW,
                DATE_CALENDAR_SYSTEM_DOC,
                "Data Mapping",
                9,
                Width.MEDIUM,
                "Date Calendar System")
            .define(
                "auto.create",
                Type.BOOLEAN,
                "false",
                Importance.MEDIUM,
                AUTO_CREATE_DOC,
                "DDL Support",
                1,
                Width.SHORT,
                "Auto-Create")
            .define(
                "auto.evolve",
                Type.BOOLEAN,
                "false",
                Importance.MEDIUM,
                AUTO_EVOLVE_DOC,
                "DDL Support",
                2,
                Width.SHORT,
                "Auto-Evolve")
            .define(
                "quote.sql.identifiers",
                Type.STRING,
                QUOTE_SQL_IDENTIFIERS_DEFAULT,
                Importance.MEDIUM,
                QUOTE_SQL_IDENTIFIERS_DOC,
                "DDL Support",
                3,
                Width.MEDIUM,
                "Quote Identifiers",
                QUOTE_METHOD_RECOMMENDER)
            .define(
                "mssql.use.merge.holdlock",
                Type.BOOLEAN,
                "true",
                Importance.LOW,
                MSSQL_USE_MERGE_HOLDLOCK_DOC,
                "DML Support",
                1,
                Width.MEDIUM,
                "SQL Server - Use HOLDLOCK in MERGE")
            .define(
                "max.retries",
                Type.INT,
                10,
                NON_NEGATIVE_INT_VALIDATOR,
                Importance.MEDIUM,
                MAX_RETRIES_DOC,
                "Retries",
                1,
                Width.SHORT,
                "Maximum Retries")
            .define(
                "retry.backoff.ms",
                Type.INT,
                3000,
                NON_NEGATIVE_INT_VALIDATOR,
                Importance.MEDIUM,
                RETRY_BACKOFF_MS_DOC,
                "Retries",
                2,
                Width.SHORT,
                "Retry Backoff (millis)")
            .defineInternal("trim.sensitive.log", Type.BOOLEAN, "false", Importance.LOW);
    public final String connectorName;
    public final String connectionUrl;
    public final String connectionUser;
    public final String connectionPassword;
    public final int connectionAttempts;
    public final long connectionBackoffMs;
    public final String tableNameFormat;
    public final int batchSize;
    public final boolean deleteEnabled;
    public final boolean replaceNullWithDefault;
    public final int maxRetries;
    public final int retryBackoffMs;
    public final boolean autoCreate;
    public final boolean autoEvolve;
    public final JdbcSinkConfig.InsertMode insertMode;
    public final JdbcSinkConfig.PrimaryKeyMode pkMode;
    public final List<String> pkFields;
    public final Set<String> fieldsWhitelist;
    public final Set<String> timestampFieldsList;
    public final String dialectName;
    public final ZoneId zoneId;
    public final ZoneId dateTimeZoneId;
    public final JdbcSinkConfig.TimestampPrecisionMode timestampPrecisionMode;
    public final EnumSet<TableType> tableTypes;
    public final boolean useHoldlockInMerge;
    public final boolean trimSensitiveLogsEnabled;
    public final DateCalendarSystem dateCalendarSystem;

    public JdbcSinkConfig(Map<?, ?> props) {
        super(CONFIG_DEF, props);
        this.connectorName = ConfigUtils.connectorName(props);
        this.connectionUrl = this.getString("connection.url");
        this.connectionUser = this.getString("connection.user");
        this.connectionPassword = this.getPasswordValue("connection.password");
        this.connectionAttempts = this.getInt("connection.attempts");
        this.connectionBackoffMs = this.getLong("connection.backoff.ms");
        this.tableNameFormat = this.getString("table.name.format").trim();
        this.batchSize = this.getInt("batch.size");
        this.deleteEnabled = this.getBoolean("delete.enabled");
        this.replaceNullWithDefault = this.getBoolean("replace.null.with.default");
        this.maxRetries = this.getInt("max.retries");
        this.retryBackoffMs = this.getInt("retry.backoff.ms");
        this.timestampFieldsList = new HashSet<>(this.getList("timestamp.fields.list"));
        this.autoCreate = this.getBoolean("auto.create");
        this.autoEvolve = this.getBoolean("auto.evolve");
        this.insertMode =
            JdbcSinkConfig.InsertMode.valueOf(this.getString("insert.mode").toUpperCase());
        this.pkMode =
            JdbcSinkConfig.PrimaryKeyMode.valueOf(this.getString("pk.mode").toUpperCase());
        this.pkFields = this.getList("pk.fields");
        this.dialectName = this.getString("dialect.name");
        this.fieldsWhitelist = new HashSet<>(this.getList("fields.whitelist"));
        String dbTimeZone = this.getString("db.timezone");
        this.zoneId = ZoneId.of(dbTimeZone);
        JdbcSinkConfig.DateTimezone dateTimezoneConfig =
            JdbcSinkConfig.DateTimezone.valueOf(this.getString("date.timezone").toUpperCase());
        this.dateTimeZoneId =
            (ZoneId)
                (dateTimezoneConfig.equals(JdbcSinkConfig.DateTimezone.UTC)
                    ? ZoneOffset.UTC
                    : this.zoneId);
        this.timestampPrecisionMode =
            JdbcSinkConfig.TimestampPrecisionMode.valueOf(
                this.getString("timestamp.precision.mode").toUpperCase());
        this.useHoldlockInMerge = this.getBoolean("mssql.use.merge.holdlock");
        this.trimSensitiveLogsEnabled = this.getBoolean("trim.sensitive.log");
        this.dateCalendarSystem =
            DateCalendarSystem.fromConfigValue(this.getString("date.calendar.system"));
        if (this.deleteEnabled && this.pkMode != JdbcSinkConfig.PrimaryKeyMode.RECORD_KEY) {
            throw new ConfigException(
                "Primary key mode must be 'record_key' when delete support is enabled");
        } else {
            this.tableTypes = TableType.parse(this.getList("table.types"));
        }
    }

    private String getPasswordValue(String key) {
        Password password = this.getPassword(key);
        return password != null ? password.value() : null;
    }

    public String connectorName() {
        return this.connectorName;
    }

    public EnumSet<TableType> tableTypes() {
        return this.tableTypes;
    }

    public Set<String> tableTypeNames() {
        return this.tableTypes().stream().map(TableType::toString).collect(Collectors.toSet());
    }

    public static void main(String... args) {
        System.out.println(CONFIG_DEF.toEnrichedRst());
    }

    public static enum DateTimezone {
        DB_TIMEZONE,
        UTC;
    }

    private static class EnumValidator implements Validator {
        private final List<String> canonicalValues;
        private final Set<String> validValues;

        private EnumValidator(List<String> canonicalValues, Set<String> validValues) {
            this.canonicalValues = canonicalValues;
            this.validValues = validValues;
        }

        public static <E> JdbcSinkConfig.EnumValidator in(E[] enumerators) {
            List<String> canonicalValues = new ArrayList<>(enumerators.length);
            Set<String> validValues = new HashSet<>(enumerators.length * 2);

            for (E e : enumerators) {
                canonicalValues.add(e.toString().toLowerCase());
                validValues.add(e.toString().toUpperCase());
                validValues.add(e.toString().toLowerCase());
            }

            return new JdbcSinkConfig.EnumValidator(canonicalValues, validValues);
        }

        public void ensureValid(String key, Object value) {
            if (!this.validValues.contains(value)) {
                throw new ConfigException(key, value, "Invalid enumerator");
            }
        }

        @Override
        public String toString() {
            return this.canonicalValues.toString();
        }
    }

    public static enum InsertMode {
        INSERT,
        UPSERT,
        UPDATE;
    }

    public static enum PrimaryKeyMode {
        NONE,
        KAFKA,
        RECORD_KEY,
        RECORD_VALUE;
    }

    public static enum TimestampPrecisionMode {
        MICROSECONDS,
        NANOSECONDS;
    }
}

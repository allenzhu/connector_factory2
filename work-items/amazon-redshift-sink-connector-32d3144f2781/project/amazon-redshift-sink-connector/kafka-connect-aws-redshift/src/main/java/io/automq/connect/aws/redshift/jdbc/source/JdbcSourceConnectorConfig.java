package io.automq.connect.aws.redshift.jdbc.source;

import com.google.re2j.Pattern;
import com.google.re2j.PatternSyntaxException;

import io.automq.connect.aws.redshift.jdbc.util.DatabaseDialectRecommender;
import io.automq.connect.aws.redshift.jdbc.util.DateCalendarSystem;
import io.automq.connect.aws.redshift.jdbc.util.DateTimeUtils;
import io.automq.connect.aws.redshift.jdbc.util.DefaultJdbcCredentialsProvider;
import io.automq.connect.aws.redshift.jdbc.util.EnumRecommender;
import io.automq.connect.aws.redshift.jdbc.util.JdbcCredentialsProvider;
import io.automq.connect.aws.redshift.jdbc.util.JdbcCredentialsProviderValidator;
import io.automq.connect.aws.redshift.jdbc.util.QuoteMethod;
import io.automq.connect.aws.redshift.jdbc.util.TimeZoneValidator;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigDef.Recommender;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.ValidString;
import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

public class JdbcSourceConnectorConfig extends AbstractConfig {
    private static final Logger LOG = LoggerFactory.getLogger(JdbcSourceConnectorConfig.class);
    private static Pattern INVALID_CHARS = Pattern.compile("[^a-zA-Z0-9._-]");
    public static final String CONNECTION_PREFIX = "connection.";
    public static final String CONNECTION_URL_CONFIG = "connection.url";
    private static final String CONNECTION_URL_DOC =
        "JDBC connection URL.\n"
            + "For example: ``jdbc:oracle:thin:@localhost:1521:orclpdb1``,"
            + " ``jdbc:mysql://localhost/db_name``,"
            + " ``jdbc:sqlserver://localhost;instance=SQLEXPRESS;databaseName=db_name``";
    private static final String CONNECTION_URL_DISPLAY = "JDBC URL";
    private static final String CONNECTION_URL_DEFAULT = "";
    public static final String CONNECTION_USER_CONFIG = "connection.user";
    private static final String CONNECTION_USER_DOC = "JDBC connection user.";
    private static final String CONNECTION_USER_DISPLAY = "JDBC User";
    public static final String CONNECTION_PASSWORD_CONFIG = "connection.password";
    private static final String CONNECTION_PASSWORD_DOC = "JDBC connection password.";
    private static final String CONNECTION_PASSWORD_DISPLAY = "JDBC Password";
    public static final String CONNECTION_ATTEMPTS_CONFIG = "connection.attempts";
    public static final String CONNECTION_ATTEMPTS_DOC =
        "Maximum number of attempts to retrieve a valid JDBC connection. Must be a positive"
            + " integer.";
    public static final String CONNECTION_ATTEMPTS_DISPLAY = "JDBC connection attempts";
    public static final int CONNECTION_ATTEMPTS_DEFAULT = 3;
    public static final String CONNECTION_BACKOFF_CONFIG = "connection.backoff.ms";
    public static final String CONNECTION_BACKOFF_DOC =
        "Backoff time in milliseconds between connection attempts.";
    public static final String CONNECTION_BACKOFF_DISPLAY =
        "JDBC connection backoff in milliseconds";
    public static final long CONNECTION_BACKOFF_DEFAULT = 10000L;
    public static final String POLL_INTERVAL_MS_CONFIG = "poll.interval.ms";
    private static final String POLL_INTERVAL_MS_DOC =
        "Frequency in ms to poll for new data in each table.";
    public static final int POLL_INTERVAL_MS_DEFAULT = 5000;
    private static final String POLL_INTERVAL_MS_DISPLAY = "Poll Interval (ms)";
    public static final String BATCH_MAX_ROWS_CONFIG = "batch.max.rows";
    private static final String BATCH_MAX_ROWS_DOC =
        "Maximum number of rows to include in a single batch when polling for new data. This"
            + " setting can be used to limit the amount of data buffered internally in the"
            + " connector.";
    public static final int BATCH_MAX_ROWS_DEFAULT = 1000;
    private static final String BATCH_MAX_ROWS_DISPLAY = "Max Rows Per Batch";
    public static final String MAX_BUFFER_SIZE_CONFIG = "max.buffer.size";
    private static final String MAX_BUFFER_SIZE_DISPLAY = "Maximum Buffer Size";
    private static final String MAX_BUFFER_SIZE_DOC =
        "The maximum number of records from the source database that can be buffered into"
            + " memory. The default of 0 means a buffer size will be based on the maximum batch"
            + " size.";
    static final int MAX_BUFFER_SIZE_DEFAULT = 0;
    public static final String POLL_LINGER_MS_CONFIG = "poll.linger.ms";
    public static final String POLL_LINGER_MS_DISPLAY = "Poll Linger Milliseconds";
    public static final long POLL_LINGER_MS_DEFAULT = Duration.ofSeconds(5L).toMillis();
    protected static final String POLL_LINGER_MS_DOC =
        "The maximum time to wait for a record before returning an empty batch. The default is"
            + " 5 seconds.";
    public static final String NUMERIC_PRECISION_MAPPING_CONFIG = "numeric.precision.mapping";
    private static final String NUMERIC_PRECISION_MAPPING_DOC =
        "Whether or not to attempt mapping NUMERIC values by precision to integral types. This"
            + " option is now deprecated. A future version may remove it completely. Please use"
            + " ``numeric.mapping`` instead.";
    public static final boolean NUMERIC_PRECISION_MAPPING_DEFAULT = false;
    public static final String NUMERIC_MAPPING_CONFIG = "numeric.mapping";
    private static final String NUMERIC_PRECISION_MAPPING_DISPLAY =
        "Map Numeric Values By Precision (deprecated)";
    private static final String NUMERIC_MAPPING_DOC =
        "Map NUMERIC values by precision and optionally scale to integral or decimal types.\n"
            + "  * Use ``none`` if all NUMERIC columns are to be represented by Connect's"
            + " DECIMAL logical type.\n"
            + "  * Use ``best_fit`` if NUMERIC columns should be cast to Connect's INT8, INT16,"
            + " INT32, INT64, or FLOAT64 based upon the column's precision and scale. This"
            + " option may still represent the NUMERIC value as Connect DECIMAL if it cannot be"
            + " cast to a native type without losing precision. For example, a NUMERIC(20) type"
            + " with precision 20 would not be able to fit in a native INT64 without"
            + " overflowing and thus would be retained as DECIMAL.\n"
            + "  * Use ``best_fit_eager_double`` if in addition to the properties of"
            + " ``best_fit`` described above, it is desirable to always cast NUMERIC columns"
            + " with scale to Connect FLOAT64 type, despite potential of loss in accuracy.\n"
            + "  * Use ``precision_only`` to map NUMERIC columns based only on the column's"
            + " precision assuming that column's scale is 0.\n"
            + "  * The ``none`` option is the default, but may lead to serialization issues"
            + " with Avro since Connect's DECIMAL type is mapped to its binary representation,"
            + " and ``best_fit`` will often be preferred since it maps to the most appropriate"
            + " primitive type.";
    public static final String NUMERIC_MAPPING_DEFAULT = null;
    private static final String NUMERIC_MAPPING_DISPLAY =
        "Map Numeric Values, Integral or Decimal, By Precision and Scale";
    private static final EnumRecommender NUMERIC_MAPPING_RECOMMENDER =
        EnumRecommender.in(JdbcSourceConnectorConfig.NumericMapping.values());
    public static final String DIALECT_NAME_CONFIG = "dialect.name";
    private static final String DIALECT_NAME_DISPLAY = "Database Dialect";
    public static final String DIALECT_NAME_DEFAULT = "";
    private static final String DIALECT_NAME_DOC =
        "The name of the database dialect that should be used for this connector. By default"
            + " this is empty, and the connector automatically determines the dialect based"
            + " upon the JDBC connection URL. Use this if you want to override that behavior"
            + " and use a specific dialect. All properly-packaged dialects in the JDBC"
            + " connector plugin can be used.";
    public static final String MODE_CONFIG = "mode";
    private static final String MODE_DOC =
        "The mode for updating a table each time it is polled. Options include:\n"
            + "  * bulk: perform a bulk load of the entire table each time it is polled\n"
            + "  * incrementing: use a strictly incrementing column on each table to detect"
            + " only new rows. Note that this will not detect modifications or deletions of"
            + " existing rows.\n"
            + "  * timestamp: use a timestamp (or timestamp-like) column to detect new and"
            + " modified rows. This assumes the column is updated with each write, and that"
            + " values are monotonically incrementing, but not necessarily unique.\n"
            + "  * timestamp+incrementing: use two columns, a timestamp column that detects new"
            + " and modified rows and a strictly incrementing column which provides a globally"
            + " unique ID for updates so each row can be assigned a unique stream offset.";
    private static final String MODE_DISPLAY = "Table Loading Mode";
    public static final String MODE_UNSPECIFIED = "";
    public static final String MODE_BULK = "bulk";
    public static final String MODE_TIMESTAMP = "timestamp";
    public static final String MODE_INCREMENTING = "incrementing";
    public static final String MODE_TIMESTAMP_INCREMENTING = "timestamp+incrementing";
    public static final String INCREMENTING_COLUMN_NAME_CONFIG = "incrementing.column.name";
    private static final String INCREMENTING_COLUMN_NAME_DOC =
        "The name of the strictly incrementing column to use to detect new rows. Any empty"
            + " value indicates the column should be autodetected by looking for an"
            + " auto-incrementing column. This column may not be nullable.";
    public static final String INCREMENTING_COLUMN_NAME_DEFAULT = "";
    private static final String INCREMENTING_COLUMN_NAME_DISPLAY = "Incrementing Column Name";
    public static final String TIMESTAMP_COLUMN_NAME_CONFIG = "timestamp.column.name";
    private static final String TIMESTAMP_COLUMN_NAME_DOC =
        "Comma separated list of one or more timestamp columns to detect new or modified rows"
            + " using the COALESCE SQL function. Rows whose first non-null timestamp value is"
            + " greater than the largest previous timestamp value seen will be discovered with"
            + " each poll. At least one column should not be nullable.";
    public static final String TIMESTAMP_COLUMN_NAME_DEFAULT = "";
    private static final String TIMESTAMP_COLUMN_NAME_DISPLAY = "Timestamp Column Name";
    public static final String TIMESTAMP_COLUMN_MAPPING_CONFIG = "timestamp.columns.mapping";
    private static final String TIMESTAMP_COLUMN_MAPPING_DOC =
        "A comma separated list of table regex to timestamp columns mappings. On specifying"
            + " multiple timestamp columns, COALESCE SQL function would be used to find out the"
            + " effective timestamp for a row. Expected format is"
            + " ``regex1:[col1|col2],regex2:[col3]``. Regexes would be matched against the"
            + " fully-qualified table names of tables. Every table included for capture should"
            + " match exactly one of the provided mappings. An example for a valid input would"
            + " be ``SCHEMA1.EMPLOYEES.SALARY.*:[UPDATED_AT|MODIFIED_AT],ACCOUNTS.*:[CHANGED_AT]``";
    private static final String TIMESTAMP_COLUMN_MAPPING_DISPLAY =
        "Table to timestamp columns mappings";
    public static final String INCREMENTING_COLUMN_MAPPING_CONFIG = "incrementing.column.mapping";
    private static final String INCREMENTING_COLUMN_MAPPING_DOC =
        "A comma separated list of table regex to incrementing column mappings. Expected format"
            + " is ``regex1:col2,regex2:col1``. Regexes would be matched against the"
            + " fully-qualified table names of tables. Every table included for capture should"
            + " match exactly one of the provided mappings. An example for a valid input would"
            + " be ``SCHEMA1.EMPLOYEES.SALARY*:EMP_ID,ACCOUNTS.*:ID``";
    private static final String INCREMENTING_COLUMN_MAPPING_DISPLAY =
        "Table to incrementing column mappings";
    public static final String TIMESTAMP_INITIAL_CONFIG = "timestamp.initial";
    public static final Long TIMESTAMP_INITIAL_DEFAULT = null;
    public static final Long TIMESTAMP_INITIAL_CURRENT = -1L;
    public static final String TIMESTAMP_INITIAL_DOC =
        "The epoch timestamp used for initial queries that use timestamp criteria. Use -1 to"
            + " use the current time. If not specified, all data will be retrieved.";
    public static final String TIMESTAMP_INITIAL_DISPLAY = "Unix time value of initial timestamp";
    public static final String TIMESTAMP_GRANULARITY_CONFIG = "timestamp.granularity";
    public static final String TIMESTAMP_GRANULARITY_DOC =
        "Define the granularity of the Timestamp column. Options include: \n"
            + "  * connect_logical (default): represents timestamp values using Kafka Connect's"
            + " built-in representations \n"
            + "  * micros_long: represents timestamp values as micros since epoch\n"
            + "  * micros_string: represents timestamp values as micros since epoch in string\n"
            + "  * micros_iso_datetime_string: uses iso format 'yyyy-MM-dd'T'HH:mm:ss.SSSSSS'\n"
            + "  * nanos_long: represents timestamp values as nanos since epoch\n"
            + "  * nanos_string: represents timestamp values as nanos since epoch in string\n"
            + "  * nanos_iso_datetime_string: uses iso format"
            + " 'yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS'\n";
    public static final String TIMESTAMP_GRANULARITY_DISPLAY =
        "Timestamp granularity for timestamp columns";
    private static final EnumRecommender TIMESTAMP_GRANULARITY_RECOMMENDER =
        EnumRecommender.in(JdbcSourceConnectorConfig.TimestampGranularity.values());
    public static final String TABLE_MONITORING_STARTUP_POLLING_LIMIT_MS_CONFIG =
        "table.monitoring.startup.polling.limit.ms";
    public static final long TABLE_MONITORING_STARTUP_POLLING_LIMIT_MS_DEFAULT = 10000L;
    public static final String TABLE_POLL_INTERVAL_MS_CONFIG = "table.poll.interval.ms";
    private static final String TABLE_POLL_INTERVAL_MS_DOC =
        "Frequency in ms to poll for new or removed tables, which may result in updated task"
            + " configurations to start polling for data in added tables or stop polling for"
            + " data in removed tables.";
    public static final long TABLE_POLL_INTERVAL_MS_DEFAULT = 60000L;
    private static final String TABLE_POLL_INTERVAL_MS_DISPLAY =
        "Metadata Change Monitoring Interval (ms)";
    public static final String TABLE_WHITELIST_CONFIG = "table.whitelist";
    private static final String TABLE_WHITELIST_DOC =
        "List of tables to include in copying. If specified, ``table.blacklist`` may not be"
            + " set. Use a comma-separated list to specify multiple tables (for example,"
            + " ``table.whitelist: \"User, Address, Email\"``).";
    public static final String TABLE_WHITELIST_DEFAULT = "";
    private static final String TABLE_WHITELIST_DISPLAY = "Table Whitelist";
    public static final String TABLE_BLACKLIST_CONFIG = "table.blacklist";
    private static final String TABLE_BLACKLIST_DOC =
        "List of tables to exclude from copying. If specified, ``table.whitelist`` may not be"
            + " set. Use a comma-separated list to specify multiple tables (for example,"
            + " ``table.blacklist: \"User, Address, Email\"``).";
    public static final String TABLE_BLACKLIST_DEFAULT = "";
    private static final String TABLE_BLACKLIST_DISPLAY = "Table Blacklist";
    public static final String TABLE_INCLUDE_LIST_CONFIG = "table.include.list";
    private static final String TABLE_INCLUDE_LIST_DOC =
        "A comma-separated list of regular expressions that match the fully-qualified names of"
            + " tables to be copied. Use a comma-separated list to specify multiple regular"
            + " expressions. Table names are case-sensitive. For example, ``table.include.list:"
            + " \"schema1.customer.*,schema2.order.*\"``. If specified, the legacy configs of"
            + " ``table.whitelist``, and ``table.blacklist`` cannot be set.";
    private static final String TABLE_INCLUDE_LIST_DISPLAY = "Tables Included (Regex)";
    public static final String TABLE_EXCLUDE_LIST_CONFIG = "table.exclude.list";
    private static final String TABLE_EXCLUDE_LIST_DOC =
        "A comma-separated list of regular expressions that match the fully-qualified names of"
            + " tables not to be copied. This only applies to tables that match the include"
            + " list. REQUIRES ``table.include.list`` to be specified. Use a comma-separated"
            + " list to specify multiple regular expressions. Table names are case-sensitive."
            + " For example, ``table.exclude.list: \".*.temp.*,.*.staging.*\"``. If specified,"
            + " ``table.whitelist`` and ``table.blacklist`` cannot not be set.";
    private static final String TABLE_EXCLUDE_LIST_DISPLAY = "Tables Excluded (Regex)";
    public static final String SCHEMA_PATTERN_CONFIG = "schema.pattern";
    private static final String SCHEMA_PATTERN_DOC =
        "Schema pattern to fetch table metadata from the database.\n"
            + "  * ``\"\"`` retrieves those without a schema.\n"
            + "  * null (default) indicates that the schema name is not used to narrow the"
            + " search and that all table metadata is fetched, regardless of the schema.";
    private static final String SCHEMA_PATTERN_DISPLAY = "Schema pattern";
    public static final String SCHEMA_PATTERN_DEFAULT = null;
    public static final String CATALOG_PATTERN_CONFIG = "catalog.pattern";
    private static final String CATALOG_PATTERN_DOC =
        "Catalog pattern to fetch table metadata from the database.\n"
            + "  * ``\"\"`` retrieves those without a catalog \n"
            + "  * null (default) indicates that the schema name is not used to narrow the"
            + " search and that all table metadata is fetched, regardless of the catalog.";
    private static final String CATALOG_PATTERN_DISPLAY = "Schema pattern";
    public static final String CATALOG_PATTERN_DEFAULT = null;
    public static final String QUERY_CONFIG = "query";
    private static final String QUERY_DOC =
        "If specified, the query to perform to select new or updated rows. Use this setting if"
            + " you want to join tables, select subsets of columns in a table, or filter data."
            + " If used, this connector will only copy data using this query -- whole-table"
            + " copying will be disabled. Different query modes may still be used for"
            + " incremental updates, but in order to properly construct the incremental query,"
            + " it must be possible to append a WHERE clause to this query (i.e. no WHERE"
            + " clauses may be used). If you use a WHERE clause, it must handle incremental"
            + " queries itself.";
    public static final String QUERY_DEFAULT = "";
    private static final String QUERY_DISPLAY = "Query";
    public static final String TOPIC_PREFIX_CONFIG = "topic.prefix";
    private static final String TOPIC_PREFIX_DOC =
        "Prefix to prepend to table names to generate the name of the Kafka topic to publish"
            + " data to, or in the case of a custom query, the full name of the topic to"
            + " publish to.";
    private static final String TOPIC_PREFIX_DISPLAY = "Topic Prefix";
    public static final String VALIDATE_NON_NULL_CONFIG = "validate.non.null";
    private static final String VALIDATE_NON_NULL_DOC =
        "By default, the JDBC connector will validate that all incrementing and timestamp"
            + " tables have NOT NULL set for the columns being used as their ID/timestamp. If"
            + " the tables don't, JDBC connector will fail to start. Setting this to false will"
            + " disable these checks.";
    public static final boolean VALIDATE_NON_NULL_DEFAULT = true;
    private static final String VALIDATE_NON_NULL_DISPLAY = "Validate Non Null";
    public static final String DATE_CALENDAR_SYSTEM_CONFIG = "date.calendar.system";
    private static final String DATE_CALENDAR_SYSTEM_DOC =
        "The time elapsed from epoch populated in the end table topic for DATE or TIMESTAMP"
            + " type columns can have two different values based upon the Calendar used to"
            + " interpret it. If LEGACY is used, it will use the hybrid Gregorian/Julian"
            + " calendar which was the default in the older java date time APIs. However, if"
            + " 'PROLEPTIC_GREGORIAN' is used, then it will use the proleptic gregorian"
            + " calendar which extends the Gregorian rules backward indefinitely and does not"
            + " apply the 1582 cutover. This matches the behavior of modern Java date/time APIs"
            + " (java.time). This is defaulted to LEGACY for backward compatibility. Changing"
            + " this configuration on an existing connector might lead to a drift in the kafka"
            + " topic record values.";
    public static final String DATE_CALENDAR_SYSTEM_DEFAULT = DateCalendarSystem.LEGACY.toString();
    private static final String DATE_CALENDAR_SYSTEM_DISPLAY = "Date Calendar System";
    public static final String TIMESTAMP_DELAY_INTERVAL_MS_CONFIG = "timestamp.delay.interval.ms";
    private static final String TIMESTAMP_DELAY_INTERVAL_MS_DOC =
        "How long to wait after a row with certain timestamp appears before we include it in"
            + " the result. You may choose to add some delay to allow transactions with earlier"
            + " timestamp to complete. The first execution will fetch all available records"
            + " (i.e. starting at timestamp 0) until current time minus the delay. Every"
            + " following execution will get data from the last time we fetched until current"
            + " time minus the delay.";
    public static final long TIMESTAMP_DELAY_INTERVAL_MS_DEFAULT = 0L;
    private static final String TIMESTAMP_DELAY_INTERVAL_MS_DISPLAY = "Delay Interval (ms)";
    public static final String DB_TIMEZONE_CONFIG = "db.timezone";
    public static final String DB_TIMEZONE_DEFAULT = "UTC";
    private static final String DB_TIMEZONE_CONFIG_DOC =
        "Name of the JDBC timezone used in the connector when querying with time-based"
            + " criteria. Defaults to UTC.";
    private static final String DB_TIMEZONE_CONFIG_DISPLAY = "DB time zone";
    public static final String QUOTE_SQL_IDENTIFIERS_CONFIG = "quote.sql.identifiers";
    public static final String QUOTE_SQL_IDENTIFIERS_DEFAULT = QuoteMethod.ALWAYS.name().toString();
    public static final String QUOTE_SQL_IDENTIFIERS_DOC =
        "When to quote table names, column names, and other identifiers in SQL statements. For"
            + " backward compatibility, the default is ``always``. Identifiers containing"
            + " control characters are always rejected. With ``never``, identifiers also may"
            + " not contain ``;``, SQL comment sequences (including ``#`` on MySQL and"
            + " MariaDB), whitespace, quote characters, parentheses, or commas, since they"
            + " cannot be used unquoted.";
    public static final String QUOTE_SQL_IDENTIFIERS_DISPLAY = "Quote Identifiers";
    public static final String QUERY_SUFFIX_CONFIG = "query.suffix";
    public static final String QUERY_SUFFIX_DEFAULT = "";
    public static final String QUERY_SUFFIX_DOC =
        "Suffix to append at the end of the generated query.";
    public static final String QUERY_SUFFIX_DISPLAY = "Query suffix";
    public static final String QUERY_RETRIES_CONFIG = "query.retry.attempts";
    public static final String QUERY_RETRIES_DEFAULT = "-1";
    public static final String QUERY_RETRIES_DOC =
        "Number of times to retry SQL exceptions encountered when executing queries.";
    public static final String QUERY_RETRIES_DISPLAY = "Query Retry Attempts";
    public static final String CREDENTIALS_PROVIDER_CONFIG_PREFIX = "jdbc.credentials.provider.";
    public static final String CREDENTIALS_PROVIDER_CLASS_CONFIG =
        "jdbc.credentials.provider.class";
    public static final Class<? extends JdbcCredentialsProvider>
        CREDENTIALS_PROVIDER_CLASS_DEFAULT = DefaultJdbcCredentialsProvider.class;
    public static final String CREDENTIALS_PROVIDER_CLASS_DISPLAY =
        "JDBC Credentials Provider Class";
    public static final String CREDENTIALS_PROVIDER_CLASS_DOC =
        "Credentials provider or provider chain to use for authentication to database. By"
            + " default the connector uses ``"
            + DefaultJdbcCredentialsProvider.class.getName()
            + "``.";
    private static final EnumRecommender QUOTE_METHOD_RECOMMENDER =
        EnumRecommender.in(QuoteMethod.values());
    public static final String DATABASE_GROUP = "Database";
    public static final String MODE_GROUP = "Mode";
    public static final String CONNECTOR_GROUP = "Connector";
    private static final Recommender MODE_DEPENDENTS_RECOMMENDER =
        new JdbcSourceConnectorConfig.ModeDependentsRecommender();
    public static final String TABLE_TYPE_DEFAULT = "TABLE";
    public static final String TABLE_TYPE_CONFIG = "table.types";
    private static final String TABLE_TYPE_DOC =
        "By default, the JDBC connector will only detect tables with type TABLE from the source"
            + " Database. This config allows a command separated list of table types to"
            + " extract. Options include:\n"
            + "  * TABLE\n"
            + "  * VIEW\n"
            + "  * SYSTEM TABLE\n"
            + "  * GLOBAL TEMPORARY\n"
            + "  * LOCAL TEMPORARY\n"
            + "  * ALIAS\n"
            + "  * SYNONYM\n"
            + "  In most cases it only makes sense to have either TABLE or VIEW.";
    private static final String TABLE_TYPE_DISPLAY = "Table Types";
    public static final String TRANSACTION_ISOLATION_MODE_DEFAULT =
        JdbcSourceConnectorConfig.TransactionIsolationMode.DEFAULT.name();
    public static final String TRANSACTION_ISOLATION_MODE_CONFIG = "transaction.isolation.mode";
    private static final String TRANSACTION_ISOLATION_MODE_DOC =
        "Mode to control which transaction isolation level is used when running queries against"
            + " the database. By default no explicit transaction isolationmode is set."
            + " SQL_SERVER_SNAPSHOT will only workagainst a connector configured to write to"
            + " Sql Server.  Options include:\n"
            + "  * DEFAULT\n"
            + "   * READ_UNCOMMITED\n"
            + "  * READ_COMMITED\n"
            + "  * REPEATABLE_READ\n"
            + "  * SERIALIZABLE\n"
            + "  * SQL_SERVER_SNAPSHOT\n";
    private static final String TRANSACTION_ISOLATION_MODE_DISPLAY = "Transaction Isolation Mode";
    private static final EnumRecommender TRANSACTION_ISOLATION_MODE_RECOMMENDER =
        EnumRecommender.in(JdbcSourceConnectorConfig.TransactionIsolationMode.values());
    private static final String SqlServerDatabaseDialectName = "SqlServerDatabaseDialect";
    public static final ConfigDef CONFIG_DEF = baseConfigDef();

    private static Validator regexListValidator() {
        return new Validator() {
            public void ensureValid(String name, Object value) {
                for (String regex : (List<String>) value) {
                    try {
                        Pattern.compile(regex.trim());
                    } catch (PatternSyntaxException failure) {
                        throw new ConfigException(
                            name,
                            value,
                            String.format(
                                "Must be a valid comma-separated list of regular expression"
                                    + " patterns: %s",
                                failure.getMessage()));
                    }
                }
            }

            @Override
            public String toString() {
                return "a valid comma-separated list of Java regular expressions";
            }
        };
    }

    private static Validator tableRegexToMultipleColumnsValidator() {
        return new Validator() {
            public void ensureValid(String name, Object value) {
                for (String mapping : (List<String>) value) {
                    this.validateMapping(name, mapping.trim());
                }
            }

            private void validateMapping(String configName, String mapping) {
                String[] parts = mapping.split(":", -1);
                if (parts.length != 2) {
                    throw new ConfigException(
                        configName,
                        mapping,
                        "Invalid format. Expected 'regex:[col1|col2|...]'");
                } else {
                    String regex = parts[0].trim();

                    try {
                        Pattern.compile(regex);
                    } catch (Exception failure) {
                        throw new ConfigException(
                            configName,
                            regex,
                            String.format(
                                "Invalid regular expression: %s", failure.getMessage()));
                    }

                    String columnsList = parts[1].trim();
                    if (columnsList.startsWith("[") && columnsList.endsWith("]")) {
                        String columnsContent = columnsList.substring(1, columnsList.length() - 1);
                        if (columnsContent.trim().isEmpty()) {
                            throw new ConfigException(
                                configName, columnsList, "Columns list cannot be empty");
                        } else {
                            String[] columns = columnsContent.split("\\|", -1);

                            for (String column : columns) {
                                String trimmedColumn = column.trim();
                                if (trimmedColumn.isEmpty()) {
                                    throw new ConfigException(
                                        configName,
                                        columnsList,
                                        "Every column name should be non-empty string");
                                }
                            }
                        }
                    } else {
                        throw new ConfigException(
                            configName,
                            columnsList,
                            "Columns list must be enclosed in square brackets");
                    }
                }
            }

            @Override
            public String toString() {
                return "a list of mappings in the format 'regex:[col1|col2|...]' where regex is a"
                    + " valid Java regular expression and columns are valid column names";
            }
        };
    }

    private static Validator tableRegexToSingleColumnValidator() {
        return new Validator() {
            public void ensureValid(String name, Object value) {
                for (String mapping : (List<String>) value) {
                    this.validateMapping(name, mapping.trim());
                }
            }

            private void validateMapping(String configName, String mapping) {
                String[] parts = mapping.split(":", -1);
                if (parts.length != 2) {
                    throw new ConfigException(
                        configName, mapping, "Invalid format. Expected 'regex:columnName'");
                } else {
                    String regex = parts[0].trim();

                    try {
                        Pattern.compile(regex);
                    } catch (Exception failure) {
                        throw new ConfigException(
                            configName,
                            regex,
                            String.format(
                                "Invalid regular expression: %s", failure.getMessage()));
                    }

                    String columnName = parts[1].trim();
                    if (columnName.isEmpty()) {
                        throw new ConfigException(
                            configName, columnName, "Column name cannot be empty");
                    }
                }
            }

            @Override
            public String toString() {
                return "a list of mappings in the format 'regex:columnName' where regex is a valid"
                    + " Java regular expression and columnName is a valid column name";
            }
        };
    }

    public static ConfigDef baseConfigDef() {
        ConfigDef config = new ConfigDef();
        addDatabaseOptions(config);
        addModeOptions(config);
        addConnectorOptions(config);
        return config;
    }

    private static final void addDatabaseOptions(ConfigDef config) {
        int orderInGroup = 0;
        orderInGroup = addConnectionOptions(config, orderInGroup);
        orderInGroup = addTableFilteringOptions(config, orderInGroup);
        addSchemaAndDialectOptions(config, orderInGroup);
    }

    private static int addConnectionOptions(ConfigDef config, int orderInGroup) {
        config.define(
                "connection.url",
                Type.STRING,
                "",
                Importance.HIGH,
                CONNECTION_URL_DOC,
                "Database",
                ++orderInGroup,
                Width.LONG,
                "JDBC URL",
                Arrays.asList("table.whitelist", "table.blacklist"))
            .define(
                "connection.user",
                Type.STRING,
                null,
                Importance.HIGH,
                "JDBC connection user.",
                "Database",
                ++orderInGroup,
                Width.LONG,
                "JDBC User")
            .define(
                "connection.password",
                Type.PASSWORD,
                null,
                Importance.HIGH,
                "JDBC connection password.",
                "Database",
                ++orderInGroup,
                Width.SHORT,
                "JDBC Password")
            .define(
                "jdbc.credentials.provider.class",
                Type.CLASS,
                CREDENTIALS_PROVIDER_CLASS_DEFAULT,
                new JdbcCredentialsProviderValidator(),
                Importance.LOW,
                CREDENTIALS_PROVIDER_CLASS_DOC,
                "Database",
                ++orderInGroup,
                Width.LONG,
                "JDBC Credentials Provider Class")
            .define(
                "connection.attempts",
                Type.INT,
                3,
                Range.atLeast(1),
                Importance.LOW,
                CONNECTION_ATTEMPTS_DOC,
                "Database",
                ++orderInGroup,
                Width.SHORT,
                "JDBC connection attempts")
            .define(
                "connection.backoff.ms",
                Type.LONG,
                10000L,
                Importance.LOW,
                CONNECTION_BACKOFF_DOC,
                "Database",
                ++orderInGroup,
                Width.SHORT,
                "JDBC connection backoff in milliseconds");
        return orderInGroup;
    }

    private static int addTableFilteringOptions(ConfigDef config, int orderInGroup) {
        config.define(
                "table.whitelist",
                Type.LIST,
                "",
                Importance.MEDIUM,
                TABLE_WHITELIST_DOC,
                "Database",
                ++orderInGroup,
                Width.LONG,
                "Table Whitelist")
            .define(
                "table.blacklist",
                Type.LIST,
                "",
                Importance.MEDIUM,
                TABLE_BLACKLIST_DOC,
                "Database",
                ++orderInGroup,
                Width.LONG,
                "Table Blacklist")
            .define(
                "table.include.list",
                Type.LIST,
                Arrays.asList(),
                regexListValidator(),
                Importance.MEDIUM,
                TABLE_INCLUDE_LIST_DOC,
                "Database",
                ++orderInGroup,
                Width.LONG,
                "Tables Included (Regex)")
            .define(
                "table.exclude.list",
                Type.LIST,
                Arrays.asList(),
                regexListValidator(),
                Importance.MEDIUM,
                TABLE_EXCLUDE_LIST_DOC,
                "Database",
                ++orderInGroup,
                Width.LONG,
                "Tables Excluded (Regex)");
        return orderInGroup;
    }

    private static void addSchemaAndDialectOptions(ConfigDef config, int orderInGroup) {
        config.define(
                "catalog.pattern",
                Type.STRING,
                CATALOG_PATTERN_DEFAULT,
                Importance.MEDIUM,
                CATALOG_PATTERN_DOC,
                "Database",
                ++orderInGroup,
                Width.SHORT,
                "Schema pattern")
            .define(
                "schema.pattern",
                Type.STRING,
                SCHEMA_PATTERN_DEFAULT,
                Importance.HIGH,
                SCHEMA_PATTERN_DOC,
                "Database",
                ++orderInGroup,
                Width.SHORT,
                "Schema pattern")
            .define(
                "numeric.precision.mapping",
                Type.BOOLEAN,
                false,
                Importance.LOW,
                NUMERIC_PRECISION_MAPPING_DOC,
                "Database",
                ++orderInGroup,
                Width.SHORT,
                "Map Numeric Values By Precision (deprecated)")
            .define(
                "numeric.mapping",
                Type.STRING,
                NUMERIC_MAPPING_DEFAULT,
                NUMERIC_MAPPING_RECOMMENDER,
                Importance.LOW,
                NUMERIC_MAPPING_DOC,
                "Database",
                ++orderInGroup,
                Width.SHORT,
                NUMERIC_MAPPING_DISPLAY,
                NUMERIC_MAPPING_RECOMMENDER)
            .define(
                "dialect.name",
                Type.STRING,
                "",
                DatabaseDialectRecommender.INSTANCE,
                Importance.LOW,
                DIALECT_NAME_DOC,
                "Database",
                ++orderInGroup,
                Width.LONG,
                "Database Dialect",
                DatabaseDialectRecommender.INSTANCE)
            .define(
                "date.calendar.system",
                Type.STRING,
                DATE_CALENDAR_SYSTEM_DEFAULT,
                ValidString.in(DateCalendarSystem.getValidConfigValues()),
                Importance.LOW,
                DATE_CALENDAR_SYSTEM_DOC,
                "Database",
                ++orderInGroup,
                Width.MEDIUM,
                "Date Calendar System");
    }

    private static final void addModeOptions(ConfigDef config) {
        int orderInGroup = 0;
        config.define(
                "mode",
                Type.STRING,
                "",
                ValidString.in(
                    new String[]{
                        "",
                        "bulk",
                        "timestamp",
                        "incrementing",
                        "timestamp+incrementing"
                        }),
                Importance.HIGH,
                MODE_DOC,
                "Mode",
                ++orderInGroup,
                Width.MEDIUM,
                "Table Loading Mode",
                Arrays.asList(
                    "incrementing.column.name",
                    "timestamp.column.name",
                    "incrementing.column.mapping",
                    "timestamp.columns.mapping",
                    "validate.non.null"))
            .define(
                "incrementing.column.name",
                Type.STRING,
                "",
                Importance.MEDIUM,
                INCREMENTING_COLUMN_NAME_DOC,
                "Mode",
                ++orderInGroup,
                Width.MEDIUM,
                "Incrementing Column Name",
                MODE_DEPENDENTS_RECOMMENDER)
            .define(
                "timestamp.column.name",
                Type.LIST,
                "",
                Importance.MEDIUM,
                TIMESTAMP_COLUMN_NAME_DOC,
                "Mode",
                ++orderInGroup,
                Width.MEDIUM,
                "Timestamp Column Name",
                MODE_DEPENDENTS_RECOMMENDER)
            .define(
                "timestamp.columns.mapping",
                Type.LIST,
                Arrays.asList(),
                tableRegexToMultipleColumnsValidator(),
                Importance.MEDIUM,
                TIMESTAMP_COLUMN_MAPPING_DOC,
                "Mode",
                ++orderInGroup,
                Width.LONG,
                "Table to timestamp columns mappings",
                MODE_DEPENDENTS_RECOMMENDER)
            .define(
                "incrementing.column.mapping",
                Type.LIST,
                Arrays.asList(),
                tableRegexToSingleColumnValidator(),
                Importance.MEDIUM,
                INCREMENTING_COLUMN_MAPPING_DOC,
                "Mode",
                ++orderInGroup,
                Width.LONG,
                "Table to incrementing column mappings",
                MODE_DEPENDENTS_RECOMMENDER)
            .define(
                "timestamp.initial",
                Type.LONG,
                TIMESTAMP_INITIAL_DEFAULT,
                Importance.LOW,
                TIMESTAMP_INITIAL_DOC,
                "Mode",
                ++orderInGroup,
                Width.MEDIUM,
                "Unix time value of initial timestamp",
                MODE_DEPENDENTS_RECOMMENDER)
            .define(
                "validate.non.null",
                Type.BOOLEAN,
                true,
                Importance.LOW,
                VALIDATE_NON_NULL_DOC,
                "Mode",
                ++orderInGroup,
                Width.SHORT,
                "Validate Non Null",
                MODE_DEPENDENTS_RECOMMENDER)
            .define(
                "query",
                Type.STRING,
                "",
                Importance.MEDIUM,
                QUERY_DOC,
                "Mode",
                ++orderInGroup,
                Width.SHORT,
                "Query")
            .define(
                "quote.sql.identifiers",
                Type.STRING,
                QUOTE_SQL_IDENTIFIERS_DEFAULT,
                Importance.MEDIUM,
                QUOTE_SQL_IDENTIFIERS_DOC,
                "Mode",
                ++orderInGroup,
                Width.MEDIUM,
                "Quote Identifiers",
                QUOTE_METHOD_RECOMMENDER)
            .define(
                "query.suffix",
                Type.STRING,
                "",
                Importance.LOW,
                QUERY_SUFFIX_DOC,
                "Mode",
                ++orderInGroup,
                Width.MEDIUM,
                "Query suffix")
            .define(
                "transaction.isolation.mode",
                Type.STRING,
                TRANSACTION_ISOLATION_MODE_DEFAULT,
                Importance.LOW,
                TRANSACTION_ISOLATION_MODE_DOC,
                "Mode",
                ++orderInGroup,
                Width.MEDIUM,
                "Transaction Isolation Mode",
                TRANSACTION_ISOLATION_MODE_RECOMMENDER)
            .define(
                "query.retry.attempts",
                Type.INT,
                "-1",
                Importance.LOW,
                QUERY_RETRIES_DOC,
                "Mode",
                ++orderInGroup,
                Width.MEDIUM,
                "Query Retry Attempts");
    }

    private static final void addConnectorOptions(ConfigDef config) {
        int orderInGroup = 0;
        config.define(
                "table.types",
                Type.LIST,
                "TABLE",
                Importance.LOW,
                TABLE_TYPE_DOC,
                "Connector",
                ++orderInGroup,
                Width.MEDIUM,
                "Table Types")
            .define(
                "poll.interval.ms",
                Type.INT,
                5000,
                Importance.HIGH,
                POLL_INTERVAL_MS_DOC,
                "Connector",
                ++orderInGroup,
                Width.SHORT,
                "Poll Interval (ms)")
            .define(
                "batch.max.rows",
                Type.INT,
                1000,
                Importance.LOW,
                BATCH_MAX_ROWS_DOC,
                "Connector",
                ++orderInGroup,
                Width.SHORT,
                "Max Rows Per Batch")
            .define(
                "max.buffer.size",
                Type.INT,
                0,
                Importance.LOW,
                MAX_BUFFER_SIZE_DOC,
                "Connector",
                ++orderInGroup,
                Width.SHORT,
                "Maximum Buffer Size")
            .define(
                "poll.linger.ms",
                Type.LONG,
                POLL_LINGER_MS_DEFAULT,
                Importance.LOW,
                "The maximum time to wait for a record before returning an empty batch. The"
                    + " default is 5 seconds.",
                "Connector",
                ++orderInGroup,
                Width.SHORT,
                "Poll Linger Milliseconds")
            .defineInternal(
                "table.monitoring.startup.polling.limit.ms",
                Type.LONG,
                10000L,
                Importance.LOW)
            .define(
                "table.poll.interval.ms",
                Type.LONG,
                60000L,
                Importance.LOW,
                TABLE_POLL_INTERVAL_MS_DOC,
                "Connector",
                ++orderInGroup,
                Width.SHORT,
                "Metadata Change Monitoring Interval (ms)")
            .define(
                "topic.prefix",
                Type.STRING,
                "",
                new Validator() {
                    public void ensureValid(String name, Object value) {
                        if (value == null) {
                            throw new ConfigException(
                                name, value, "Topic prefix must not be null.");
                            } else {
                            String trimmed = ((String) value).trim();
                            if (trimmed.length() > 249) {
                                throw new ConfigException(
                                    name,
                                    value,
                                    "Topic prefix length must not exceed max topic name"
                                        + " length, 249 chars");
                                } else if (JdbcSourceConnectorConfig.INVALID_CHARS
                                .matcher(trimmed)
                                .find()) {
                                throw new ConfigException(
                                    name,
                                    value,
                                    "Topic prefix must not contain any character other"
                                        + " than ASCII alphanumerics, '.', '_' and"
                                        + " '-'.");
                                }
                            }
                        }
                    },
                Importance.HIGH,
                TOPIC_PREFIX_DOC,
                "Connector",
                ++orderInGroup,
                Width.MEDIUM,
                "Topic Prefix")
            .define(
                "timestamp.delay.interval.ms",
                Type.LONG,
                0L,
                Importance.HIGH,
                TIMESTAMP_DELAY_INTERVAL_MS_DOC,
                "Connector",
                ++orderInGroup,
                Width.MEDIUM,
                "Delay Interval (ms)")
            .define(
                "db.timezone",
                Type.STRING,
                "UTC",
                TimeZoneValidator.INSTANCE,
                Importance.MEDIUM,
                DB_TIMEZONE_CONFIG_DOC,
                "Connector",
                ++orderInGroup,
                Width.MEDIUM,
                "DB time zone")
            .define(
                "timestamp.granularity",
                Type.STRING,
                JdbcSourceConnectorConfig.TimestampGranularity.DEFAULT,
                TIMESTAMP_GRANULARITY_RECOMMENDER,
                Importance.LOW,
                TIMESTAMP_GRANULARITY_DOC,
                "Connector",
                ++orderInGroup,
                Width.MEDIUM,
                "Timestamp granularity for timestamp columns",
                TIMESTAMP_GRANULARITY_RECOMMENDER);
    }

    public JdbcSourceConnectorConfig(Map<String, ?> props) {
        super(CONFIG_DEF, props);
    }

    public String topicPrefix() {
        return this.getString("topic.prefix").trim();
    }

    public DateCalendarSystem getDateCalendarSystem() {
        return DateCalendarSystem.fromConfigValue(this.getString("date.calendar.system"));
    }

    protected JdbcSourceConnectorConfig(ConfigDef subclassConfigDef, Map<String, String> props) {
        super(subclassConfigDef, props);
    }

    public JdbcSourceConnectorConfig.NumericMapping numericMapping() {
        return JdbcSourceConnectorConfig.NumericMapping.get(this);
    }

    public ZoneId zoneId() {
        String dbTimeZone = this.getString("db.timezone");

        ZoneId zoneId;
        try {
            zoneId = ZoneId.of(dbTimeZone);
        } catch (Exception ignored) {
            LOG.info("Falling back to short IDs for timezone: {}", dbTimeZone);
            zoneId = ZoneId.of(dbTimeZone, ZoneId.SHORT_IDS);
        }

        return zoneId;
    }

    public int maxBatchSize() {
        return this.getInt("batch.max.rows");
    }

    public int maxBufferSize() {
        int bufferSize = this.getInt("max.buffer.size");
        if (bufferSize == 0) {
            bufferSize = this.maxBatchSize() * 4;
        }

        return bufferSize;
    }

    public Duration pollLingerMs() {
        return Duration.ofMillis(this.getLong("poll.linger.ms"));
    }

    public List<String> tableIncludeListRegexes() {
        return this.getList("table.include.list");
    }

    public List<String> tableExcludeListRegexes() {
        return this.getList("table.exclude.list");
    }

    public List<String> timestampColumnMapping() {
        return this.getList("timestamp.columns.mapping");
    }

    public List<String> incrementingColumnMapping() {
        return this.getList("incrementing.column.mapping");
    }

    public List<String> timestampColMappingRegexes() {
        return this.timestampColumnMapping().stream()
            .map(mapping -> mapping.split(":")[0].trim())
            .collect(Collectors.toList());
    }

    public List<String> incrementingColMappingRegexes() {
        return this.incrementingColumnMapping().stream()
            .map(mapping -> mapping.split(":")[0].trim())
            .collect(Collectors.toList());
    }

    public boolean modeUsesTimestampColumn() {
        String mode = this.getString("mode");
        return Arrays.asList("timestamp", "timestamp+incrementing").contains(mode);
    }

    public boolean modeUsesIncrementingColumn() {
        String mode = this.getString("mode");
        return Arrays.asList("incrementing", "timestamp+incrementing").contains(mode);
    }

    public Set<String> getTableWhitelistSet() {
        return new HashSet<>(this.getList("table.whitelist"));
    }

    public Set<String> getTableBlacklistSet() {
        return new HashSet<>(this.getList("table.blacklist"));
    }

    public Set<String> getTableIncludeListSet() {
        return new HashSet<>(this.tableIncludeListRegexes());
    }

    public Set<String> getTableExcludeListSet() {
        return new HashSet<>(this.tableExcludeListRegexes());
    }

    public List<String> getTimestampColumnName() {
        return this.getList("timestamp.column.name");
    }

    public List<String> getTimestampColumnMapping() {
        return this.timestampColumnMapping();
    }

    public String getIncrementingColumnName() {
        return this.getString("incrementing.column.name");
    }

    public List<String> getIncrementingColumnMapping() {
        return this.incrementingColumnMapping();
    }

    public static void main(String[] args) {
        System.out.println(CONFIG_DEF.toEnrichedRst());
    }

    static class CachedRecommenderValues {
        private final Map<String, Object> lastConfig;
        private final List<Object> results;
        private final long expiryTimeInMillis;

        public CachedRecommenderValues() {
            this(null, null, 0L);
        }

        public CachedRecommenderValues(
            Map<String, Object> lastConfig, List<Object> results, long expiryTimeInMillis) {
            this.lastConfig = lastConfig;
            this.results = results;
            this.expiryTimeInMillis = expiryTimeInMillis;
        }

        public List<Object> cachedValue(Map<String, Object> config, long currentTimeInMillis) {
            if (currentTimeInMillis < this.expiryTimeInMillis
                && this.lastConfig != null
                && this.lastConfig.equals(config)) {
                JdbcSourceConnectorConfig.LOG.trace(
                    "Returning Cached values for the given configuration.");
                return this.results;
            } else {
                return null;
            }
        }
    }

    static class CachingRecommender implements Recommender {
        private final Time time;
        private final long cacheDurationInMillis;
        private final AtomicReference<JdbcSourceConnectorConfig.CachedRecommenderValues>
            cachedValues =
                new AtomicReference<>(
                    new JdbcSourceConnectorConfig.CachedRecommenderValues());
        private final Recommender delegate;

        public CachingRecommender(Recommender delegate, Time time, long cacheDurationInMillis) {
            this.delegate = delegate;
            this.time = time;
            this.cacheDurationInMillis = cacheDurationInMillis;
        }

        public List<Object> validValues(String name, Map<String, Object> config) {
            List<Object> results =
                this.cachedValues.get().cachedValue(config, this.time.milliseconds());
            if (results != null) {
                JdbcSourceConnectorConfig.LOG.debug("Returning cached table names: {}", results);
                return results;
            } else {
                JdbcSourceConnectorConfig.LOG.trace("Fetching table names");
                results = this.delegate.validValues(name, config);
                JdbcSourceConnectorConfig.LOG.debug("Caching table names: {}", results);
                long expireTime = this.time.milliseconds() + this.cacheDurationInMillis;
                this.cachedValues.set(
                    new JdbcSourceConnectorConfig.CachedRecommenderValues(
                        config, results, expireTime));
                return results;
            }
        }

        public boolean visible(String name, Map<String, Object> config) {
            return true;
        }
    }

    private static class ModeDependentsRecommender implements Recommender {
        private ModeDependentsRecommender() {
        }

        public List<Object> validValues(String name, Map<String, Object> config) {
            return new LinkedList<>();
        }

        public boolean visible(String name, Map<String, Object> config) {
            String mode = (String) config.get("mode");
            return this.isVisibleForMode(name, mode);
        }

        private boolean isVisibleForMode(String name, String mode) {
            switch (mode) {
                case "bulk":
                    return false;
                case "timestamp":
                    return this.isTimestampModeDependentField(name);
                case "incrementing":
                    return this.isIncrementingModeDependentField(name);
                case "timestamp+incrementing":
                    return this.isTimestampIncrementingModeField(name);
                case "":
                    throw new ConfigException("Query mode must be specified");
                default:
                    throw new ConfigException("Invalid mode: " + mode);
            }
        }

        private boolean isTimestampModeDependentField(String name) {
            return name.equals("timestamp.column.name")
                || name.equals("timestamp.columns.mapping")
                || name.equals("validate.non.null");
        }

        private boolean isIncrementingModeDependentField(String name) {
            return name.equals("incrementing.column.name")
                || name.equals("incrementing.column.mapping")
                || name.equals("validate.non.null");
        }

        private boolean isTimestampIncrementingModeField(String name) {
            return this.isTimestampModeDependentField(name)
                || this.isIncrementingModeDependentField(name);
        }
    }

    public static enum NumericMapping {
        NONE,
        PRECISION_ONLY,
        BEST_FIT,
        BEST_FIT_EAGER_DOUBLE;

        private static final Map<String, JdbcSourceConnectorConfig.NumericMapping> reverse =
            new HashMap<>(values().length);

        public static JdbcSourceConnectorConfig.NumericMapping get(String prop) {
            return reverse.get(prop.toLowerCase(Locale.ROOT));
        }

        public static JdbcSourceConnectorConfig.NumericMapping get(
            JdbcSourceConnectorConfig config) {
            String newMappingConfig = config.getString("numeric.mapping");
            if (newMappingConfig != null) {
                return get(config.getString("numeric.mapping"));
            } else {
                return config.getBoolean("numeric.precision.mapping") ? PRECISION_ONLY : NONE;
            }
        }

        static {
            for (JdbcSourceConnectorConfig.NumericMapping val : values()) {
                reverse.put(val.name().toLowerCase(Locale.ROOT), val);
            }
        }
    }

    public static enum TimestampGranularity {
        CONNECT_LOGICAL(
            optional ->
                optional
                    ? org.apache.kafka.connect.data.Timestamp.builder()
                        .optional()
                        .build()
                    : org.apache.kafka.connect.data.Timestamp.builder().build(),
            (timestamp, tz) -> timestamp,
            (timestamp, tz) -> (Timestamp) timestamp),
        MICROS_LONG(
            optional -> optional ? Schema.OPTIONAL_INT64_SCHEMA : Schema.INT64_SCHEMA,
            (timestamp, tz) -> DateTimeUtils.toEpochMicros(timestamp),
            (epochMicros, tz) -> DateTimeUtils.toMicrosTimestamp((Long) epochMicros)),
        MICROS_STRING(
            optional -> optional ? Schema.OPTIONAL_STRING_SCHEMA : Schema.STRING_SCHEMA,
            (timestamp, tz) -> DateTimeUtils.toEpochMicrosString(timestamp),
            (epochMicrosString, tz) -> {
                try {
                    return DateTimeUtils.toMicrosTimestamp((String) epochMicrosString);
                    } catch (NumberFormatException failure) {
                    throw new ConnectException(
                        "Invalid timestamp with micros-string granularity", failure);
                    }
                }),
        MICROS_ISO_DATETIME_STRING(
            optional -> optional ? Schema.OPTIONAL_STRING_SCHEMA : Schema.STRING_SCHEMA,
            DateTimeUtils::toIsoDateMicrosTimeString,
            (toIsoDateMicrosTimeString, tz) ->
                DateTimeUtils.toTimestampFromIsoDateMicrosTime(
                    (String) toIsoDateMicrosTimeString, tz)),
        NANOS_LONG(
            optional -> optional ? Schema.OPTIONAL_INT64_SCHEMA : Schema.INT64_SCHEMA,
            (timestamp, tz) -> DateTimeUtils.toEpochNanos(timestamp),
            (epochNanos, tz) -> DateTimeUtils.toTimestamp((Long) epochNanos)),
        NANOS_STRING(
            optional -> optional ? Schema.OPTIONAL_STRING_SCHEMA : Schema.STRING_SCHEMA,
            (timestamp, tz) -> DateTimeUtils.toEpochNanosString(timestamp),
            (epochNanosString, tz) -> {
                try {
                    return DateTimeUtils.toTimestamp((String) epochNanosString);
                    } catch (NumberFormatException failure) {
                    throw new ConnectException(
                        "Invalid timestamp with nanos-string granularity", failure);
                    }
                }),
        NANOS_ISO_DATETIME_STRING(
            optional -> optional ? Schema.OPTIONAL_STRING_SCHEMA : Schema.STRING_SCHEMA,
            DateTimeUtils::toIsoDateTimeString,
            (isoDateTimeString, tz) ->
                DateTimeUtils.toTimestampFromIsoDateTime((String) isoDateTimeString, tz));

        public final Function<Boolean, Schema> schemaFunction;
        public final BiFunction<Timestamp, ZoneId, Object> fromTimestamp;
        public final BiFunction<Object, ZoneId, Timestamp> toTimestamp;
        public static final String DEFAULT = CONNECT_LOGICAL.name().toLowerCase(Locale.ROOT);
        private static final Map<String, JdbcSourceConnectorConfig.TimestampGranularity> reverse =
            new HashMap<>(values().length);

        public static JdbcSourceConnectorConfig.TimestampGranularity get(
            JdbcSourceConnectorConfig config) {
            String tsGranularity = config.getString("timestamp.granularity");
            return reverse.get(tsGranularity.toLowerCase(Locale.ROOT));
        }

        private TimestampGranularity(
            Function<Boolean, Schema> schemaFunction,
            BiFunction<Timestamp, ZoneId, Object> fromTimestamp,
            BiFunction<Object, ZoneId, Timestamp> toTimestamp) {
            this.schemaFunction = schemaFunction;
            this.fromTimestamp = fromTimestamp;
            this.toTimestamp = toTimestamp;
        }

        static {
            for (JdbcSourceConnectorConfig.TimestampGranularity val : values()) {
                reverse.put(val.name().toLowerCase(Locale.ROOT), val);
            }
        }
    }

    public static enum TransactionIsolationMode {
        DEFAULT,
        READ_UNCOMMITTED,
        READ_COMMITTED,
        REPEATABLE_READ,
        SERIALIZABLE,
        SQL_SERVER_SNAPSHOT;

        public static int get(JdbcSourceConnectorConfig.TransactionIsolationMode mode) {
            switch (mode) {
                case READ_UNCOMMITTED:
                    return 1;
                case READ_COMMITTED:
                    return 2;
                case REPEATABLE_READ:
                    return 4;
                case SERIALIZABLE:
                    return 8;
                case SQL_SERVER_SNAPSHOT:
                    return 4096;
                default:
                    return -1;
            }
        }
    }
}

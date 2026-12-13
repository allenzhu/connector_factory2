package io.automq.connect.databricks.deltalake;

import io.automq.connect.s3.shaded.S3SinkConnectorConfig;
import io.automq.connect.s3.shaded.format.parquet.ParquetFormat;
import io.automq.connect.s3.shaded.storage.S3Storage;
import io.automq.connect.storage.partitioner.DefaultPartitioner;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;

public class DatabricksDeltaLakeSinkConnectorConfig extends AbstractConfig {
    private static final String VALID_HOST_NAME_SUFFIX = ".cloud.databricks.com";
    private static final String VALID_SQL_HTTP_PATH_PREFIX = "/sql/";
    private static final String VALID_DATA_SCIENCE_HTTP_PATH_PREFIX = "sql/protocolv1/o/";
    public static final String DELTA_LAKE_HOST_NAME_CONFIG = "delta.lake.host.name";
    public static final Object DELTA_LAKE_HOST_NAME_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String DELTA_LAKE_HOST_NAME_DOC =
            "The host name used to connect to Delta Lake.";
    public static final String DELTA_LAKE_HOST_NAME_DISPLAY = "Delta Lake Host Name";
    public static final String DELTA_LAKE_HTTP_PATH_CONFIG = "delta.lake.http.path";
    public static final Object DELTA_LAKE_HTTP_PATH_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String DELTA_LAKE_HTTP_PATH_DOC =
            "The HTTP path used to connect to Delta Lake.";
    public static final String DELTA_LAKE_HTTP_PATH_DISPLAY = "Delta Lake HTTP Path";
    public static final String DELTA_LAKE_TOKEN_CONFIG = "delta.lake.token";
    public static final Object DELTA_LAKE_TOKEN_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String DELTA_LAKE_TOKEN_DOC =
            "The personal access token used to authenticate the user when co"
                    + "nnecting to Delta Lake via JDBC.";
    public static final String DELTA_LAKE_TOKEN_DISPLAY = "Delta Lake Token";
    public static final String DELTA_LAKE_CATALOG_CONFIG = "delta.lake.catalog";
    public static final String DELTA_LAKE_CATALOG_DEFAULT = "";
    public static final String DELTA_LAKE_CATALOG_DOC =
            "The destination catalog under which the destination database an"
                    + "d tables are located.";
    public static final String DELTA_LAKE_CATALOG_DISPLAY = "Delta Lake Catalog";
    public static final String DELTA_LAKE_DATABASE_CONFIG = "delta.lake.database";
    public static final String DELTA_LAKE_DATABASE_DEFAULT = "default";
    public static final String DELTA_LAKE_DATABASE_DOC =
            "The destination database under which the destination tables are" + " located.";
    public static final String DELTA_LAKE_DATABASE_DISPLAY = "Delta Lake Database";
    public static final String DELTA_LAKE_TABLE_FORMAT_CONFIG = "delta.lake.table.format";
    public static final Object DELTA_LAKE_TABLE_FORMAT_DEFAULT = "${topic}";
    public static final String DELTA_LAKE_TABLE_FORMAT_DOC =
            "A format string for the destination table name, which may conta"
                    + "in '${topic}' as a placeholder for the originating topic name.F"
                    + "or example, to create a table named ``kafka-orders`` based on a"
                    + " |ak| topic named ``orders``, you would enter ``kafka-${topic}`"
                    + "` in this field. Note that you must use the ``${topic}`` placeh"
                    + "older if you have multiple originating topics.";
    public static final String DELTA_LAKE_TABLE_FORMAT_DISPLAY = "Delta Lake Table Format";
    public static final String DELTA_LAKE_TOPIC2TABLE_MAP_CONFIG = "delta.lake.topic2table.map";
    public static final String DELTA_LAKE_TOPIC2TABLE_MAP_DEFAULT = "";
    public static final String DELTA_LAKE_TOPIC2TABLE_MAP_DOC =
            "Map of topics to tables (optional). Create mapping as comma-sep"
                    + "arated tuples. For example: ``<topic-1>:<table-1>,<topic-2>:<ta"
                    + "ble-2>,...``. If you use this property, the connector ignores a"
                    + "ny string entered for ``delta.lake.table.format``.";
    public static final String DELTA_LAKE_TOPIC2TABLE_MAP_DISPLAY = "Delta Lake Topic2Table Map";
    public static final String DELTA_LAKE_TABLE_AUTO_CREATE_CONFIG = "delta.lake.table.auto.create";
    public static final boolean DELTA_LAKE_TABLE_AUTO_CREATE_DEFAULT = false;
    public static final String DELTA_LAKE_TABLE_AUTO_CREATE_DOC =
            "Whether to automatically create the destination table based on "
                    + "record schema if it does not exist.";
    public static final String DELTA_LAKE_TABLE_AUTO_CREATE_DISPLAY =
            "Delta Lake Table Auto Create";
    public static final String DELTA_LAKE_TABLES_LOCATION_CONFIG = "delta.lake.tables.location";
    public static final String DELTA_LAKE_TABLES_LOCATION_DEFAULT = "";
    public static final String DELTA_LAKE_TABLES_LOCATION_DOC =
            "The underlying location where the data in the Delta Lake table(" + "s) is stored.";
    public static final String DELTA_LAKE_TABLES_LOCATION_DISPLAY = "Delta Lake Table Location";
    public static final String DELTA_LAKE_TABLE2PARTITION_MAP_CONFIG =
            "delta.lake.table2partition.map";
    public static final String DELTA_LAKE_TABLE2PARTITION_MAP_DEFAULT = "";
    public static final String DELTA_LAKE_TABLE2PARTITION_MAP_DOC =
            "Map of tables to partition fields (optional). Format: comma-sep"
                    + "arated tuples, e.g. <table-1>:<partition-1>, <table-2>:<partiti"
                    + "on-2>,... Note: multiple partitions can be specified per table,"
                    + " please add a separate tuple for each partition.";
    public static final String DELTA_LAKE_TABLE2PARTITION_MAP_DISPLAY =
            "Delta Lake Table2Partition Map";
    public static final String DELTA_LAKE_USER_AGENT_CONFIG = "delta.lake.user.agent";
    public static final String DELTA_LAKE_USER_AGENT_DEFAULT = "ConfluentPlatform";
    public static final String STAGING_S3_MAX_FILES_PER_CYCLE_CONFIG =
            "staging.s3.max.files.per.cycle";
    public static final int STAGING_S3_MAX_FILES_PER_CYCLE_DEFAULT = 10000;
    public static final String STAGING_S3_MAX_FILES_PER_CYCLE_DOC =
            "The maximum number of S3 staging files to process per put cycle"
                    + ". When the staging bucket contains more files than this limit, "
                    + "the connector processes files in batches across multiple cycles"
                    + ". This prevents the connector from timing out when a large back"
                    + "log of files exists. If fewer files exist, all files are proces"
                    + "sed.";
    public static final String STAGING_S3_MAX_FILES_PER_CYCLE_DISPLAY = "Max S3 Files Per Cycle";
    public static final String STAGING_S3_ACCESS_KEY_ID_CONFIG = "staging.s3.access.key.id";
    public static final Object STAGING_S3_ACCESS_KEY_ID_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String STAGING_S3_ACCESS_KEY_ID_DOC =
            "The AWS access key ID used to authenticate personal AWS credent"
                    + "ials such as IAM credentials. These credentials are used to acc"
                    + "ess the S3 staging bucket.";
    public static final String STAGING_S3_ACCESS_KEY_ID_DISPLAY = "Staging S3 Access Key ID";
    public static final String STAGING_S3_SECRET_ACCESS_KEY_CONFIG = "staging.s3.secret.access.key";
    public static final Object STAGING_S3_SECRET_ACCESS_KEY_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String STAGING_S3_SECRET_ACCESS_KEY_DOC =
            "The secret access key ID used to authenticate personal AWS cred"
                    + "entials such as IAM credentials. These credentials are used to "
                    + "access the S3 staging bucket.";
    public static final String STAGING_S3_SECRET_ACCESS_KEY_DISPLAY =
            "Staging S3 Secret Access Key";
    public static final String STAGING_BUCKET_NAME_CONFIG = "staging.bucket.name";
    public static final Object STAGING_BUCKET_NAME_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    public static final String STAGING_BUCKET_NAME_DOC =
            "The S3 staging bucket where files get written to from Kafka and"
                    + " subsequently copied from into the Databricks Delta Lake table";
    public static final String STAGING_BUCKET_NAME_DISPLAY = "Staging Bucket Name";
    public static final String FLUSH_INTERVAL_MS_CONFIG = "flush.interval.ms";
    public static final Object FLUSH_INTERVAL_MS_DEFAULT = 300000;
    public static final String FLUSH_INTERVAL_MS_DOC =
            "The time interval in milliseconds to periodically invoke file c"
                    + "ommits. This configuration ensures that file commits are invoke"
                    + "d at every configured interval. Time of commit will be adjusted"
                    + " to 00:00 of selected timezone. The commit will be performed at"
                    + " the scheduled time, regardless of the previous commit time or "
                    + "number of messages. This configuration is useful when you have "
                    + "to commit your data based on current server time, for example a"
                    + "t the beginning of every hour. The default value is ``300000`` "
                    + "ms";
    public static final String FLUSH_INTERVAL_MS_DISPLAY = "Flush Interval (ms)";
    private final String deltaLakeHostName = this.getString("delta.lake.host.name");
    private final String deltaLakeHttpPath = this.getString("delta.lake.http.path");
    private final Password token = this.getPassword("delta.lake.token");
    private final String deltaLakeCatalog = this.getString("delta.lake.catalog");
    private final String deltaLakeDatabase = this.getString("delta.lake.database");
    private final String tableFormat = this.getString("delta.lake.table.format");
    private final Map<String, String> topic2TableMap =
            DatabricksDeltaLakeSinkConnectorConfig.parseTopic2TableMap(
                    this.getString("delta.lake.topic2table.map"));
    private final boolean deltaLakeTableAutoCreate =
            this.getBoolean("delta.lake.table.auto.create");
    private final String deltaLakeTablesLocation = this.getString("delta.lake.tables.location");
    private final Map<String, List<String>> table2PartitionMap =
            DatabricksDeltaLakeSinkConnectorConfig.parseTable2PartitionMap(
                    this.getString("delta.lake.table2partition.map"));
    private final String deltaLakeUserAgent = this.getString("delta.lake.user.agent");
    private final String stagingS3AccessKeyId;
    private final Password stagingS3SecretAccessKey;
    private final String stagingBucketName = this.getString("staging.bucket.name");
    private final int stagingS3MaxFilesPerCycle = this.getInt("staging.s3.max.files.per.cycle");
    private final long flushIntervalMs;
    private S3SinkConnectorConfig s3SinkConnectorConfig;

    public DatabricksDeltaLakeSinkConnectorConfig(Map<String, String> originals) {
        super(DatabricksDeltaLakeSinkConnectorConfig.config(), originals);
        this.stagingS3AccessKeyId = this.getString(STAGING_S3_ACCESS_KEY_ID_CONFIG);
        this.stagingS3SecretAccessKey = this.getPassword(STAGING_S3_SECRET_ACCESS_KEY_CONFIG);
        this.flushIntervalMs = this.getLong(FLUSH_INTERVAL_MS_CONFIG);
        this.s3SinkConnectorConfig =
                new S3SinkConnectorConfig(this.hardCodeS3Properties(originals));
    }

    public static ConfigDef config() {
        ConfigDef result = new ConfigDef();
        DatabricksDeltaLakeSinkConnectorConfig.defineDatabricksDeltaLakeConfigs(result);
        DatabricksDeltaLakeSinkConnectorConfig.defineS3Configs(result);
        return result;
    }

    private static void defineDatabricksDeltaLakeConfigs(ConfigDef configDef) {
        int orderInGroup = 0;
        String databricksDeltaLakeGroup = "Databricks Delta Lake";
        configDef
                .define(
                        DELTA_LAKE_HOST_NAME_CONFIG,
                        ConfigDef.Type.STRING,
                        DELTA_LAKE_HOST_NAME_DEFAULT,
                        new HostNameValidator(),
                        ConfigDef.Importance.HIGH,
                        DELTA_LAKE_HOST_NAME_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.LONG,
                        DELTA_LAKE_HOST_NAME_DISPLAY)
                .define(
                        DELTA_LAKE_HTTP_PATH_CONFIG,
                        ConfigDef.Type.STRING,
                        DELTA_LAKE_HTTP_PATH_DEFAULT,
                        new HttpPathValidator(),
                        ConfigDef.Importance.HIGH,
                        DELTA_LAKE_HTTP_PATH_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.LONG,
                        DELTA_LAKE_HTTP_PATH_DISPLAY)
                .define(
                        DELTA_LAKE_TOKEN_CONFIG,
                        ConfigDef.Type.PASSWORD,
                        DELTA_LAKE_TOKEN_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        DELTA_LAKE_TOKEN_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        DELTA_LAKE_TOKEN_DISPLAY)
                .define(
                        DELTA_LAKE_CATALOG_CONFIG,
                        ConfigDef.Type.STRING,
                        "",
                        ConfigDef.Importance.LOW,
                        DELTA_LAKE_CATALOG_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        DELTA_LAKE_CATALOG_DISPLAY)
                .define(
                        DELTA_LAKE_DATABASE_CONFIG,
                        ConfigDef.Type.STRING,
                        DELTA_LAKE_DATABASE_DEFAULT,
                        ConfigDef.Importance.LOW,
                        DELTA_LAKE_DATABASE_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        DELTA_LAKE_DATABASE_DISPLAY)
                .define(
                        DELTA_LAKE_TABLE_FORMAT_CONFIG,
                        ConfigDef.Type.STRING,
                        DELTA_LAKE_TABLE_FORMAT_DEFAULT,
                        ConfigDef.Importance.MEDIUM,
                        DELTA_LAKE_TABLE_FORMAT_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        DELTA_LAKE_TABLE_FORMAT_DISPLAY)
                .define(
                        DELTA_LAKE_TOPIC2TABLE_MAP_CONFIG,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        new Topic2TableValidator(),
                        ConfigDef.Importance.LOW,
                        DELTA_LAKE_TOPIC2TABLE_MAP_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.LONG,
                        DELTA_LAKE_TOPIC2TABLE_MAP_DISPLAY)
                .define(
                        DELTA_LAKE_TABLE_AUTO_CREATE_CONFIG,
                        ConfigDef.Type.BOOLEAN,
                        false,
                        ConfigDef.Importance.MEDIUM,
                        DELTA_LAKE_TABLE_AUTO_CREATE_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        DELTA_LAKE_TABLE_AUTO_CREATE_DISPLAY)
                .define(
                        DELTA_LAKE_TABLES_LOCATION_CONFIG,
                        ConfigDef.Type.STRING,
                        "",
                        ConfigDef.Importance.HIGH,
                        DELTA_LAKE_TABLES_LOCATION_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.LONG,
                        DELTA_LAKE_TABLES_LOCATION_DISPLAY)
                .define(
                        DELTA_LAKE_TABLE2PARTITION_MAP_CONFIG,
                        ConfigDef.Type.STRING,
                        "",
                        ConfigDef.Importance.LOW,
                        DELTA_LAKE_TABLE2PARTITION_MAP_DOC,
                        databricksDeltaLakeGroup,
                        ++orderInGroup,
                        ConfigDef.Width.LONG,
                        DELTA_LAKE_TABLE2PARTITION_MAP_DISPLAY)
                .defineInternal(
                        DELTA_LAKE_USER_AGENT_CONFIG,
                        ConfigDef.Type.STRING,
                        DELTA_LAKE_USER_AGENT_DEFAULT,
                        ConfigDef.Importance.LOW);
    }

    private static void defineS3Configs(ConfigDef configDef) {
        int orderInGroup = 0;
        String s3Group = "S3";
        configDef
                .define(
                        STAGING_S3_ACCESS_KEY_ID_CONFIG,
                        ConfigDef.Type.STRING,
                        STAGING_S3_ACCESS_KEY_ID_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        STAGING_S3_ACCESS_KEY_ID_DOC,
                        s3Group,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        STAGING_S3_ACCESS_KEY_ID_DISPLAY)
                .define(
                        STAGING_S3_SECRET_ACCESS_KEY_CONFIG,
                        ConfigDef.Type.PASSWORD,
                        STAGING_S3_SECRET_ACCESS_KEY_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        STAGING_S3_SECRET_ACCESS_KEY_DOC,
                        s3Group,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        STAGING_S3_SECRET_ACCESS_KEY_DISPLAY)
                .define(
                        STAGING_BUCKET_NAME_CONFIG,
                        ConfigDef.Type.STRING,
                        STAGING_BUCKET_NAME_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        STAGING_BUCKET_NAME_DOC,
                        s3Group,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        STAGING_BUCKET_NAME_DISPLAY)
                .define(
                        FLUSH_INTERVAL_MS_CONFIG,
                        ConfigDef.Type.LONG,
                        FLUSH_INTERVAL_MS_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        FLUSH_INTERVAL_MS_DOC,
                        s3Group,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        FLUSH_INTERVAL_MS_DISPLAY)
                .define(
                        STAGING_S3_MAX_FILES_PER_CYCLE_CONFIG,
                        ConfigDef.Type.INT,
                        (Object) 10000,
                        ConfigDef.Range.atLeast(1),
                        ConfigDef.Importance.LOW,
                        STAGING_S3_MAX_FILES_PER_CYCLE_DOC,
                        s3Group,
                        ++orderInGroup,
                        ConfigDef.Width.MEDIUM,
                        STAGING_S3_MAX_FILES_PER_CYCLE_DISPLAY);
    }

    public String deltaLakeHostName() {
        return this.deltaLakeHostName;
    }

    public String deltaLakeHttpPath() {
        return this.deltaLakeHttpPath;
    }

    public Password token() {
        return this.token;
    }

    public String deltaLakeCatalog() {
        return this.deltaLakeCatalog;
    }

    public String deltaLakeDatabase() {
        return this.deltaLakeDatabase;
    }

    public String tableFormat() {
        return this.tableFormat;
    }

    public Map<String, String> topic2TableMap() {
        return this.topic2TableMap;
    }

    public boolean deltaLakeTableAutoCreate() {
        return this.deltaLakeTableAutoCreate;
    }

    public String deltaLakeTablesLocation() {
        return this.deltaLakeTablesLocation;
    }

    public Map<String, List<String>> table2PartitionMap() {
        return this.table2PartitionMap;
    }

    public String deltaLakeUserAgent() {
        return this.deltaLakeUserAgent;
    }

    public String stagingBucketName() {
        return this.stagingBucketName;
    }

    public int stagingS3MaxFilesPerCycle() {
        return this.stagingS3MaxFilesPerCycle;
    }

    public S3SinkConnectorConfig s3SinkConnectorConfig() {
        return this.s3SinkConnectorConfig;
    }

    private static Map<String, String> parseTopic2TableMap(String topic2TableMapString) {
        if (topic2TableMapString.isEmpty()) {
            return null;
        }
        HashMap<String, String> topic2TableMap = new HashMap<String, String>();
        for (String str : topic2TableMapString.split(",")) {
            String[] tt = str.split(":");
            if (tt.length != 2) {
                throw new ConfigException(
                        DELTA_LAKE_TOPIC2TABLE_MAP_CONFIG,
                        topic2TableMapString,
                        "One of the topic to table mappings had an invalid format.");
            }
            String topic = tt[0].trim();
            String table = tt[1].trim();
            if (topic.isEmpty() || table.isEmpty()) {
                throw new ConfigException(
                        DELTA_LAKE_TOPIC2TABLE_MAP_CONFIG,
                        topic2TableMapString,
                        "One of the topic to table mappings had an invalid format.");
            }
            if (topic2TableMap.containsKey(topic)) {
                throw new ConfigException(
                        DELTA_LAKE_TOPIC2TABLE_MAP_CONFIG,
                        topic2TableMapString,
                        String.format(
                                "The topic name %s is duplicated. Topic names cannot be"
                                        + " duplicated.",
                                topic));
            }
            if (topic2TableMap.containsValue(table)) {
                throw new ConfigException(
                        DELTA_LAKE_TOPIC2TABLE_MAP_CONFIG,
                        topic2TableMapString,
                        String.format(
                                "The table name %s is duplicated. Table names cannot be"
                                        + " duplicated.",
                                table));
            }
            topic2TableMap.put(topic, table);
        }
        if (topic2TableMap.isEmpty()) {
            return null;
        }
        return topic2TableMap;
    }

    private static Map<String, List<String>> parseTable2PartitionMap(
            String table2PartitionMapString) {
        if (table2PartitionMapString.isEmpty()) {
            return null;
        }
        HashMap<String, List<String>> table2PartitionMap = new HashMap<String, List<String>>();
        for (String str : table2PartitionMapString.split(",")) {
            String[] tt = str.split(":");
            if (tt.length != 2) {
                throw new ConfigException(
                        DELTA_LAKE_TABLE2PARTITION_MAP_CONFIG,
                        table2PartitionMapString,
                        "One of the table to partition mappings had an invalid format.");
            }
            String table = tt[0].trim();
            String partition = tt[1].trim();
            if (table.isEmpty() || partition.isEmpty()) {
                throw new ConfigException(
                        DELTA_LAKE_TABLE2PARTITION_MAP_CONFIG,
                        table2PartitionMapString,
                        "One of the table to partition mappings had an invalid format.");
            }
            List partitions = table2PartitionMap.getOrDefault(table, new ArrayList());
            partitions.add(partition);
            table2PartitionMap.put(table, partitions);
        }
        if (table2PartitionMap.isEmpty()) {
            return null;
        }
        return table2PartitionMap;
    }

    private Map<String, String> hardCodeS3Properties(Map<String, String> properties) {
        properties.put("aws.access.key.id", this.stagingS3AccessKeyId);
        properties.put("aws.secret.access.key", this.stagingS3SecretAccessKey.value());
        properties.put("format.class", ParquetFormat.class.getName());
        properties.put("flush.size", Integer.toString(Integer.MAX_VALUE));
        properties.put("s3.retry.backoff.ms", "1");
        properties.put("partitioner.class", DefaultPartitioner.class.getName());
        properties.put("storage.class", S3Storage.class.getName());
        properties.put("s3.object.tagging", "true");
        properties.put("s3.object.behavior.on.tagging.error", "fail");
        properties.put("timezone", "UTC");
        properties.put("s3.bucket.name", this.stagingBucketName);
        properties.put("rotate.schedule.interval.ms", Long.toString(this.flushIntervalMs));
        properties.put(
                "behavior.on.null.values",
                S3SinkConnectorConfig.IgnoreOrFailBehavior.IGNORE.name());
        return properties;
    }

    public static void main(String[] args) {
        System.out.println(DatabricksDeltaLakeSinkConnectorConfig.config().toEnrichedRst());
    }

    private static class Table2PartitionValidator implements ConfigDef.Validator {
        private Table2PartitionValidator() {
        }

        @Override
        public void ensureValid(String name, Object table2PartitionMap) {
            DatabricksDeltaLakeSinkConnectorConfig.parseTable2PartitionMap(
                    (String) table2PartitionMap);
        }
    }

    private static class Topic2TableValidator implements ConfigDef.Validator {
        private Topic2TableValidator() {
        }

        @Override
        public void ensureValid(String name, Object topic2TableMap) {
            DatabricksDeltaLakeSinkConnectorConfig.parseTopic2TableMap((String) topic2TableMap);
        }
    }

    private static class HttpPathValidator implements ConfigDef.Validator {
        private HttpPathValidator() {
        }

        @Override
        public void ensureValid(String name, Object httpPath) {
            String httpPathString = (String) httpPath;
            if (httpPathString != null) {
                if (httpPathString.contains(";")) {
                    throw new ConfigException(
                            name,
                            httpPath,
                            "The HTTP path contains a semicolon. The HTTP path must begin wi"
                                    + "th 'sql/protocolv1/o/' and cannot contain a semicolon.");
                }
                if (!httpPathString.startsWith(
                        DatabricksDeltaLakeSinkConnectorConfig.VALID_SQL_HTTP_PATH_PREFIX)
                        && !httpPathString.startsWith(
                        DatabricksDeltaLakeSinkConnectorConfig
                                .VALID_DATA_SCIENCE_HTTP_PATH_PREFIX)) {
                    throw new ConfigException(
                            name,
                            httpPath,
                            "The HTTP path did not begin with either '/sql/' or"
                                    + " 'sql/protocolv1/o/'. The HTTP path must being with '/sql/' if"
                                    + " you wish to connect to a SQL endpoint in a SQL environment or"
                                    + " with 'sql/protocolv1/o/' if you wish to connect to a Data"
                                    + " Science and Engineering environment. The HTTP path must also"
                                    + " not contain a semicolon.");
                }
            }
        }
    }

    private static class HostNameValidator implements ConfigDef.Validator {
        private HostNameValidator() {
        }

        @Override
        public void ensureValid(String name, Object hostName) {
            String hostNameString = (String) hostName;
            if (hostNameString != null) {
                if (hostNameString.contains(";")) {
                    throw new ConfigException(
                            name,
                            hostName,
                            "The host name contains a semicolon. The host name must end with"
                                    + " '.cloud.databricks.com' and cannot contain a semicolon.");
                }
                if (!hostNameString.endsWith(
                        DatabricksDeltaLakeSinkConnectorConfig.VALID_HOST_NAME_SUFFIX)) {
                    throw new ConfigException(
                            name,
                            hostName,
                            "The host name did not end with '.cloud.databricks.com'. The host name"
                                    + " must end with '.cloud.databricks.com' and cannot contain a"
                                    + " semicolon.");
                }
            }
        }
    }
}

package io.automq.connect.databricks.deltalake;

import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.GetObjectTaggingRequest;
import com.amazonaws.services.s3.model.ListObjectsV2Request;
import com.amazonaws.services.s3.model.ListObjectsV2Result;
import com.amazonaws.services.s3.model.Tag;
import com.google.common.base.Stopwatch;
import io.automq.connect.databricks.deltalake.util.AllowlistedFailureReason;
import io.automq.connect.databricks.deltalake.util.RetryUtil;
import io.automq.connect.databricks.deltalake.util.SafeExceptionTrace;
import io.automq.connect.s3.shaded.S3SinkConnectorConfig;
import io.automq.connect.s3.shaded.S3SinkTask;
import io.automq.connect.s3.shaded.storage.S3Storage;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DatabricksDeltaLakeSinkTask extends SinkTask {
    private static final Logger log = LoggerFactory.getLogger(DatabricksDeltaLakeSinkTask.class);
    private static final String S3_END_OFFSET_TAG = "endOffset";
    private static final String JDBC_CONNECTION_PROPERTY = "token";
    private static final String S3_TOP_LEVEL_DIRECTORY = "topics";
    private static final String DATABRICKS_JDBC_DRIVER_CLASS = "com.databricks.client.jdbc.Driver";
    String jdbcDriverClass = "com.databricks.client.jdbc.Driver";
    String legacyJdbcDriverClass = "com.simba.spark.jdbc.Driver";
    private static final int DELTA_LAKE_FAILED_OP_RETRY_COUNT_MAX = 3;
    private static final int DELTA_LAKE_FAILED_OP_RETRY_EXP_BACKOFF_IN_MILLIS = 200;
    private static final List<List<String>> RETRYABLE_DELTA_LAKE_MESSAGE_MARKERS =
            Collections.unmodifiableList(
                    Arrays.asList(
                            Arrays.asList(
                                    "DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION",
                                    "Cannot create table"),
                            Arrays.asList(
                                    "ProtocolChangedException",
                                    "protocol version of the Delta table has been changed by a"
                                            + " concurrent update")));
    private static final String RETRYABLE_CONNECTION_EXCEPTION = "NoHttpResponseException";
    private final Set<TopicPartition> topicPartitions = new HashSet<TopicPartition>();
    private final Map<TopicPartition, List<S3File>> lastBatchPushedToDeltaLake =
            new HashMap<TopicPartition, List<S3File>>();
    String jdbcUrl;
    Set<String> createdTables;
    boolean useTableFormat = true;
    DatabricksDeltaLakeSinkConnectorConfig config;
    S3SinkTask s3SinkTask;
    AmazonS3 s3;
    Connection connection;
    Stopwatch stopwatch = Stopwatch.createStarted();

    @Override
    public void start(Map<String, String> settings) {
        this.config = new DatabricksDeltaLakeSinkConnectorConfig(settings);
        this.jdbcUrl =
                DatabricksDeltaLakeSinkTask.buildJdbcUrl(
                        this.config.deltaLakeHostName(),
                        this.config.deltaLakeHttpPath(),
                        this.config.deltaLakeUserAgent());
        if (this.config.topic2TableMap() != null) {
            this.useTableFormat = false;
        }
        this.s3SinkTask = new S3SinkTaskHelper(this.context);
        this.s3SinkTask.start(settings);
        S3SinkConnectorConfig s3SinkConnectorConfig = this.config.s3SinkConnectorConfig();
        S3Storage s3Storage =
                new S3Storage(s3SinkConnectorConfig, s3SinkConnectorConfig.getString("store.url"));
        this.s3 = s3Storage.newS3Client(s3SinkConnectorConfig);
        this.connection = this.deltaLakeConnection();
        this.createdTables = new HashSet<String>();
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        this.stopwatch = Stopwatch.createStarted();
        this.runIfDebugLog(
                () ->
                        log.debug(
                                "Beginning put with {} records: {}",
                                (Object) records.size(),
                                (Object) this.stopwatch.elapsed(TimeUnit.MILLISECONDS)));
        Map<TopicPartition, List<S3File>> deletedFiles =
                this.cleanUpS3Bucket(records, this.lastBatchPushedToDeltaLake);
        this.subtract(this.lastBatchPushedToDeltaLake, deletedFiles);
        this.putRecordsInS3Bucket(records);
        this.copyS3ObjectsIntoDeltaLake();
        this.runIfDebugLog(
                () ->
                        log.debug(
                                "Finished put: {}",
                                (Object) this.stopwatch.elapsed(TimeUnit.MILLISECONDS)));
    }

    Map<TopicPartition, List<S3File>> cleanUpS3Bucket(
            Collection<SinkRecord> records, Map<TopicPartition, List<S3File>> s3Files) {
        this.runIfDebugLog(
                () ->
                        log.debug(
                                "Cleaning up S3 bucket: {}",
                                (Object) this.stopwatch.elapsed(TimeUnit.MILLISECONDS)));
        HashMap<TopicPartition, List<S3File>> deletedFiles =
                new HashMap<TopicPartition, List<S3File>>();
        Map<TopicPartition, Long> minOffsets = this.minOffsetsForTopicPartitions(records);
        for (TopicPartition topicPartition : minOffsets.keySet()) {
            List<S3File> s3FileList = s3Files.getOrDefault(topicPartition, Collections.emptyList());
            for (S3File file : s3FileList) {
                if (file.endOffset() >= minOffsets.get(topicPartition)) continue;
                log.debug("Deleting already processed S3 object {}", (Object) file.name());
                this.s3.deleteObject(this.config.stagingBucketName(), file.name());
                if (!deletedFiles.containsKey(topicPartition)) {
                    deletedFiles.put(topicPartition, new ArrayList());
                }
                ((List) deletedFiles.get(topicPartition)).add(file);
            }
        }
        return deletedFiles;
    }

    private void putRecordsInS3Bucket(Collection<SinkRecord> records) {
        this.runIfDebugLog(
                () ->
                        log.debug(
                                "Getting S3 files after cleaning up: {}",
                                (Object) this.stopwatch.elapsed(TimeUnit.MILLISECONDS)));
        Map<TopicPartition, List<S3File>> s3Files = this.getS3FilesAndPurgeUnTaggedOnes();
        this.runIfDebugLog(
                () ->
                        log.debug(
                                "Filtering records to send to S3: {}",
                                (Object) this.stopwatch.elapsed(TimeUnit.MILLISECONDS)));
        List<SinkRecord> recordsToPutToS3 = this.recordsToPutToS3(records, s3Files);
        this.runIfDebugLog(
                () ->
                        log.debug(
                                "Sending records to S3SinkTask: {}",
                                (Object) this.stopwatch.elapsed(TimeUnit.MILLISECONDS)));
        this.s3SinkTask.put(recordsToPutToS3);
    }

    private void copyS3ObjectsIntoDeltaLake() {
        this.runIfDebugLog(
                () ->
                        log.debug(
                                "Getting S3 files after sending new records to S3: {}",
                                (Object) this.stopwatch.elapsed(TimeUnit.MILLISECONDS)));
        Map<TopicPartition, List<S3File>> s3Files = this.getS3FilesAndPurgeUnTaggedOnes();
        if (this.contains(this.lastBatchPushedToDeltaLake, s3Files)) {
            log.debug("No new S3 objects are available to copy into DeltaLake.");
            return;
        }
        this.runIfDebugLog(
                () ->
                        log.debug(
                                "Copying S3 objects into Delta Lake for TopicPartitions: {}",
                                (Object) this.getSortedTopicPartitions(s3Files.keySet())));
        this.runIfDebugLog(
                () ->
                        log.debug(
                                "Starting COPY INTO commands: {}",
                                (Object) this.stopwatch.elapsed(TimeUnit.MILLISECONDS)));
        for (TopicPartitionsFilesSQL tpfSql : this.constructCopyIntoSqlQueries(s3Files)) {
            this.retryRunDeltaLakeOperation(() -> this.performCopyInto(tpfSql.getSqlQuery()));
            this.lastBatchPushedToDeltaLake.putAll(tpfSql.getTopicPartitionsS3Files());
        }
    }

    List<SinkRecord> recordsToPutToS3(
            Collection<SinkRecord> records, Map<TopicPartition, List<S3File>> s3Files) {
        ArrayList<SinkRecord> recordsToPutToS3 = new ArrayList<SinkRecord>();
        for (SinkRecord record : records) {
            TopicPartition topicPartition =
                    new TopicPartition(record.topic(), record.kafkaPartition());
            List<S3File> s3FileList = s3Files.getOrDefault(topicPartition, Collections.emptyList());
            if (!s3FileList.isEmpty()
                    && record.kafkaOffset() <= (s3FileList.get(s3FileList.size() - 1)).endOffset())
                continue;
            recordsToPutToS3.add(record);
            if (!this.config.deltaLakeTableAutoCreate()) continue;
            this.retryRunDeltaLakeOperation(() -> this.autoCreateTable(record));
        }
        return recordsToPutToS3;
    }

    private void subtract(
            Map<TopicPartition, List<S3File>> superMap, Map<TopicPartition, List<S3File>> subMap) {
        for (Map.Entry<TopicPartition, List<S3File>> subElem : subMap.entrySet()) {
            if (!superMap.containsKey(subElem.getKey())) continue;
            superMap.get(subElem.getKey()).removeAll((Collection) subElem.getValue());
        }
    }

    private boolean contains(
            Map<TopicPartition, List<S3File>> superMap, Map<TopicPartition, List<S3File>> subMap) {
        Set<TopicPartition> superKeySet = superMap.keySet();
        Set<TopicPartition> subKeySet = subMap.keySet();
        if (superKeySet.size() < subKeySet.size() || !superKeySet.containsAll(subKeySet)) {
            return false;
        }
        for (TopicPartition tp : subKeySet) {
            List<S3File> superList = superMap.get(tp);
            List<S3File> subList = subMap.get(tp);
            if (superList.size() >= subList.size()
                    && new HashSet<S3File>(superList).containsAll(subList)) continue;
            return false;
        }
        return true;
    }

    private Map<TopicPartition, Long> minOffsetsForTopicPartitions(Collection<SinkRecord> records) {
        HashMap<TopicPartition, Long> minOffsets = new HashMap<TopicPartition, Long>();
        for (SinkRecord record : records) {
            TopicPartition topicPartition =
                    new TopicPartition(record.topic(), record.kafkaPartition());
            Long existing = (Long) minOffsets.get(topicPartition);
            if (existing != null && record.kafkaOffset() >= existing) continue;
            minOffsets.put(topicPartition, record.kafkaOffset());
        }
        return minOffsets;
    }

    private List<String> getS3FileNamesInStagingArea() {
        ListObjectsV2Result result;
        int maxFiles = this.config.stagingS3MaxFilesPerCycle();
        ArrayList<String> allFileNames = new ArrayList<String>();
        ListObjectsV2Request request =
                new ListObjectsV2Request()
                        .withBucketName(this.config.stagingBucketName())
                        .withPrefix(S3_TOP_LEVEL_DIRECTORY);
        do {
            result = this.s3.listObjectsV2(request);
            result.getObjectSummaries().forEach(summary -> allFileNames.add(summary.getKey()));
            if (allFileNames.size() >= maxFiles) {
                log.info(
                        "Reached max files per cycle limit ({}). Remaining files will be"
                                + " processed in subsequent cycles.",
                        (Object) maxFiles);
                break;
            }
            request.setContinuationToken(result.getNextContinuationToken());
        } while (result.isTruncated());
        return allFileNames;
    }

    Map<TopicPartition, List<S3File>> getS3FilesAndPurgeUnTaggedOnes() {
        HashMap<TopicPartition, List<S3File>> s3Files = new HashMap<TopicPartition, List<S3File>>();
        ArrayList<String> untaggedFiles = new ArrayList<String>();
        for (String filePath : this.getS3FileNamesInStagingArea()) {
            TopicPartition topicPartition2 = this.getTopicPartitionFromS3FilePath(filePath);
            if (!this.isTopicPartitionOwnedByThisTask(topicPartition2)) continue;
            Long endOffset = this.getEndOffsetOfFileName(filePath);
            if (endOffset == null) {
                untaggedFiles.add(filePath);
                continue;
            }
            List<S3File> s3FileList2 = s3Files.getOrDefault(topicPartition2, new ArrayList());
            s3FileList2.add(
                    new S3File(
                            filePath,
                            topicPartition2.topic(),
                            topicPartition2.partition(),
                            endOffset));
            s3Files.put(topicPartition2, s3FileList2);
        }
        if (!untaggedFiles.isEmpty()) {
            untaggedFiles.forEach(
                    untaggedFile ->
                            this.s3.deleteObject(
                                    this.config.stagingBucketName(), (String) untaggedFile));
            log.warn(
                    "Deleted {} untagged S3 object(s): {}.",
                    (Object) untaggedFiles.size(),
                    (Object) untaggedFiles);
        }
        s3Files.forEach((topicPartition, s3FileList) -> Collections.sort(s3FileList));
        return s3Files;
    }

    private TopicPartition getTopicPartitionFromS3FilePath(String filePath)
            throws ConnectException {
        String[] splitOnSlash = filePath.split("/");
        if (splitOnSlash.length < 4) {
            throw new ConnectException(
                    String.format(
                            "The S3 staging bucket contains an invalid format file name: %s.Please"
                                    + " make sure there are no other objects in the S3 bucket other"
                                    + " than those written by the Databricks Delta Lake connector.",
                            filePath));
        }
        String[] splitOnPlus = splitOnSlash[splitOnSlash.length - 1].split("\\+");
        if (splitOnPlus.length < 3) {
            throw new ConnectException(
                    String.format(
                            "The S3 staging bucket contains an invalid format file name: %s.Please"
                                    + " make sure there are no other objects in the S3 bucket other"
                                    + " than those written by the Databricks Delta Lake connector.",
                            filePath));
        }
        String topic = splitOnPlus[0];
        int kafkaPartition = Integer.parseInt(splitOnPlus[1]);
        return new TopicPartition(topic, kafkaPartition);
    }

    private boolean isTopicPartitionOwnedByThisTask(TopicPartition topicPartition) {
        return this.topicPartitions.contains(topicPartition);
    }

    private Long getEndOffsetOfFileName(String fileName) {
        Long endOffset = null;
        List<Tag> tags =
                this.s3
                        .getObjectTagging(
                                new GetObjectTaggingRequest(
                                        this.config.stagingBucketName(), fileName))
                        .getTagSet();
        for (Tag tag : tags) {
            if (!tag.getKey().equals(S3_END_OFFSET_TAG)) continue;
            endOffset = Long.valueOf(tag.getValue());
            break;
        }
        return endOffset;
    }

    public static String buildJdbcUrl(String hostName, String httpPath, String userAgent) {
        return String.format(
                "jdbc:databricks://%s:443/default;httpPath=%s;AuthMech=3;UserAge"
                        + "ntEntry=%s;UseThriftClient=1;EnableTelemetry=0;socketTimeout=60"
                        + ";EnableQueryResultDownload=0",
                hostName, httpPath, userAgent);
    }

    static String buildLegacyJdbcUrl(String hostName, String httpPath, String userAgent) {
        return String.format(
                "jdbc:spark://%s:443/default;transportMode=http;ssl=1;httpPath=%"
                        + "s;AuthMech=3;UID=token;PWD=<personal-access-token>;UserAgentEnt"
                        + "ry=%s",
                hostName, httpPath, userAgent);
    }

    private boolean switchToLegacyDriver() {
        try {
            Class.forName(this.legacyJdbcDriverClass);
        } catch (ClassNotFoundException | LinkageError e) {
            return false;
        }
        log.warn(
                "This worker runs Java {}, which the Databricks JDBC driver does"
                        + " not support. Using the Simba Spark JDBC driver instead. Move t"
                        + "he worker to Java 11 or later.",
                (Object) System.getProperty("java.version"));
        this.jdbcDriverClass = this.legacyJdbcDriverClass;
        this.jdbcUrl =
                DatabricksDeltaLakeSinkTask.buildLegacyJdbcUrl(
                        this.config.deltaLakeHostName(),
                        this.config.deltaLakeHttpPath(),
                        this.config.deltaLakeUserAgent());
        return true;
    }

    private Connection deltaLakeConnection() {
        try {
            Class.forName(this.jdbcDriverClass);
            DriverManager.setLoginTimeout(40);
            Connection connection =
                    DriverManager.getConnection(
                            this.jdbcUrl, JDBC_CONNECTION_PROPERTY, this.config.token().value());
            return connection;
        } catch (SQLException e) {
            String reason = AllowlistedFailureReason.of(e);
            log.error(
                    "Failed to open the Delta Lake JDBC connection (SQLState={}, ven"
                            + "dorCode={}).{}",
                    e.getSQLState(),
                    e.getErrorCode(),
                    reason,
                    SafeExceptionTrace.of(e));
            throw new ConnectException(
                    String.format(
                            "Failed to open the Delta Lake JDBC connection (SQLState=%s, ven"
                                    + "dorCode=%d).%s",
                            e.getSQLState(), e.getErrorCode(), reason));
        } catch (ClassNotFoundException e) {
            throw new ConnectException(e);
        } catch (UnsupportedClassVersionError e) {
            if (this.jdbcDriverClass.equals(this.legacyJdbcDriverClass)) {
                throw new ConnectException(
                        String.format(
                                "The JDBC driver %s cannot run on Java %s.",
                                this.jdbcDriverClass, System.getProperty("java.version")),
                        e);
            }
            if (!this.switchToLegacyDriver()) {
                throw new ConnectException(
                        String.format(
                                "The Databricks JDBC driver %s needs Java 11 or later, but this"
                                        + " worker runs Java %s. On Java 8, add the Simba Spark JDBC"
                                        + " driver jar to the connector's lib folder.",
                                this.jdbcDriverClass, System.getProperty("java.version")),
                        e);
            }
            return this.deltaLakeConnection();
        } catch (RuntimeException e) {
            String reason = AllowlistedFailureReason.of(e);
            log.error(
                    "Failed to open the Delta Lake JDBC connection ({}).{}",
                    e.getClass().getName(),
                    reason,
                    SafeExceptionTrace.of(e));
            throw new ConnectException(
                    String.format(
                            "Failed to open the Delta Lake JDBC connection (%s).%s",
                            e.getClass().getName(), reason));
        }
    }

    List<TopicPartitionsFilesSQL> constructCopyIntoSqlQueries(
            Map<TopicPartition, List<S3File>> s3Files) {
        ArrayList<TopicPartitionsFilesSQL> tpfSQLs = new ArrayList<TopicPartitionsFilesSQL>();
        Map<String, List<TopicPartition>> topicToTopicPartitions = new HashMap<>();
        for (TopicPartition partition : s3Files.keySet()) {
            if (!topicToTopicPartitions.containsKey(partition.topic())) {
                topicToTopicPartitions.put(partition.topic(), new ArrayList());
            }
            topicToTopicPartitions.get(partition.topic()).add(partition);
        }
        for (String topic : topicToTopicPartitions.keySet()) {
            List<TopicPartition> topicPartitions = topicToTopicPartitions.get(topic);
            StringBuilder partitions = new StringBuilder();
            partitions.append("{");
            for (TopicPartition partition : topicPartitions) {
                partitions.append(partition.partition());
                partitions.append(",");
            }
            partitions.deleteCharAt(partitions.length() - 1);
            partitions.append("}/");
            String table = this.getTable(topic);
            String tableIdentifier = this.constructTableIdentifier(table);
            String copyIntoSql =
                    String.format(
                            "COPY INTO %s FROM 's3://%s/%s/%s' FILEFORMAT = PARQUET PATTERN "
                                    + "= 'partition=%s'",
                            tableIdentifier,
                            this.config.stagingBucketName(),
                            S3_TOP_LEVEL_DIRECTORY,
                            topic,
                            partitions);
            HashMap<TopicPartition, List<S3File>> topicSpecificS3Files =
                    new HashMap<TopicPartition, List<S3File>>(s3Files);
            topicSpecificS3Files.keySet().retainAll(topicPartitions);
            tpfSQLs.add(new TopicPartitionsFilesSQL(topic, topicSpecificS3Files, copyIntoSql));
        }
        return tpfSQLs;
    }

    private void performCopyInto(String sqlQuery) {
        try {
            this.runIfDebugLog(
                    () ->
                            log.debug(
                                    "Performing COPY INTO query: {} at time: {}",
                                    (Object) sqlQuery,
                                    (Object) this.stopwatch.elapsed(TimeUnit.MILLISECONDS)));
            this.executeSQL(sqlQuery);
        } catch (SQLException e) {
            throw new ConnectException(e);
        }
    }

    void autoCreateTable(SinkRecord record) {
        String table = this.getTable(record.topic());
        if (!this.createdTables.contains(table)) {
            this.runIfDebugLog(
                    () ->
                            log.debug(
                                    String.format(
                                            "Auto creating table %s at time: %s",
                                            table, this.stopwatch.elapsed(TimeUnit.MILLISECONDS))));
            Schema schema = record.valueSchema();
            StringBuilder tableSchema = new StringBuilder();
            for (Field field : schema.fields()) {
                tableSchema.append(field.name());
                tableSchema.append(" ");
                tableSchema.append(this.convertFieldSchemaToTableSchema(field.schema()));
                tableSchema.append(", ");
            }
            tableSchema.append("partition INT");
            StringBuilder sql = new StringBuilder();
            sql.append(
                    String.format(
                            "CREATE TABLE IF NOT EXISTS %s (%s) USING DELTA",
                            this.constructTableIdentifier(table), tableSchema));
            Map<String, List<String>> table2PartitionMap = this.config.table2PartitionMap();
            if (table2PartitionMap != null) {
                sql.append(" PARTITIONED BY (");
                sql.append(
                        String.join(
                                (CharSequence) ", ",
                                (Iterable<? extends CharSequence>) table2PartitionMap.get(table)));
                sql.append(")");
            }
            if (!this.config.deltaLakeTablesLocation().isEmpty()) {
                sql.append(String.format(" LOCATION '%s'", this.config.deltaLakeTablesLocation()));
            }
            try {
                this.executeSQL(sql.toString());
            } catch (SQLException e) {
                throw new ConnectException(e);
            }
            this.createdTables.add(table);
        }
    }

    private void executeSQL(String sql) throws SQLException {
        try (PreparedStatement statement = this.connection.prepareStatement(sql);) {
            statement.execute();
        }
    }

    public String convertFieldSchemaToTableSchema(Schema schema) {
        String tableSchema;
        String schemaName = schema.name();
        if ("org.apache.kafka.connect.data.Decimal".equals(schemaName)) {
            int precision =
                    this.getIntOrDefault(schema.parameters(), "connect.decimal.precision", 64);
            int scale = this.getIntOrDefault(schema.parameters(), "scale", 18);
            tableSchema = String.format("DECIMAL(%d, %d)", precision, scale);
        } else if ("org.apache.kafka.connect.data.Date".equals(schemaName)) {
            tableSchema = "DATE";
        } else if ("org.apache.kafka.connect.data.Time".equals(schemaName)) {
            tableSchema = "STRING";
        } else if ("org.apache.kafka.connect.data.Timestamp".equals(schemaName)) {
            tableSchema = "TIMESTAMP";
        } else {
            switch (schema.type()) {
                case INT8:
                {
                    tableSchema = "TINYINT";
                    break;
                }
                case INT16:
                {
                    tableSchema = "SHORT";
                    break;
                }
                case INT32:
                {
                    tableSchema = "INT";
                    break;
                }
                case INT64:
                {
                    tableSchema = "BIGINT";
                    break;
                }
                case FLOAT32:
                {
                    tableSchema = "FLOAT";
                    break;
                }
                case FLOAT64:
                {
                    tableSchema = "DOUBLE";
                    break;
                }
                case BOOLEAN:
                {
                    tableSchema = "BOOLEAN";
                    break;
                }
                case STRING:
                {
                    tableSchema = "STRING";
                    break;
                }
                case BYTES:
                {
                    tableSchema = "BINARY";
                    break;
                }
                default:
                {
                    throw new ConnectException(
                            "Unsupported field schema type: "
                                    + (Object) ((Object) schema.type()));
                }
            }
        }
        if (!schema.isOptional()) {
            tableSchema = tableSchema + " NOT NULL";
        }
        return tableSchema;
    }

    private int getIntOrDefault(Map<String, String> map, String key, int defaultValue) {
        if (map == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(map.getOrDefault(key, String.valueOf(defaultValue)));
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private String getTable(String topic) {
        if (this.useTableFormat) {
            return this.config.tableFormat().replace("${topic}", topic);
        }
        return this.config.topic2TableMap().get(topic);
    }

    private String constructTableIdentifier(String table) {
        StringBuilder tableIdentifier = new StringBuilder();
        if (!this.config.deltaLakeCatalog().isEmpty()) {
            tableIdentifier.append(String.format("%s.", this.config.deltaLakeCatalog()));
        }
        tableIdentifier.append(String.format("%s.%s", this.config.deltaLakeDatabase(), table));
        return tableIdentifier.toString();
    }

    @Override
    public void open(Collection<TopicPartition> partitions) {
        this.topicPartitions.addAll(partitions);
        this.lastBatchPushedToDeltaLake.clear();
        log.info(
                "Current DeltaLakeSinkTask is going to process these TopicPartit" + "ions: {}",
                (Object) this.getSortedTopicPartitions(partitions));
        this.s3SinkTask.open(partitions);
    }

    @Override
    public void close(Collection<TopicPartition> partitions) {
        this.topicPartitions.clear();
        this.lastBatchPushedToDeltaLake.clear();
        this.s3SinkTask.close(partitions);
    }

    private List<TopicPartition> getSortedTopicPartitions(Collection<TopicPartition> partitions) {
        ArrayList<TopicPartition> topicPartitions = new ArrayList<TopicPartition>(partitions);
        topicPartitions.sort(
                (tp1, tp2) -> {
                    int compTopicNames = tp1.topic().compareTo(tp2.topic());
                    int compTopicPartIDs = Integer.compare(tp1.partition(), tp2.partition());
                    return compTopicNames == 0 ? compTopicPartIDs : compTopicNames;
                });
        return topicPartitions;
    }

    @Override
    public Map<TopicPartition, OffsetAndMetadata> preCommit(
            Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        HashMap<TopicPartition, OffsetAndMetadata> offsetsToCommit =
                new HashMap<TopicPartition, OffsetAndMetadata>();
        Map<TopicPartition, List<S3File>> s3Files = this.getS3FilesAndPurgeUnTaggedOnes();
        for (TopicPartition topicPartition : s3Files.keySet()) {
            List<S3File> s3FileList = s3Files.getOrDefault(topicPartition, Collections.emptyList());
            if (s3FileList.isEmpty()) continue;
            S3File highestOffsetS3File = s3FileList.get(s3FileList.size() - 1);
            offsetsToCommit.put(
                    topicPartition, new OffsetAndMetadata(1L + highestOffsetS3File.endOffset()));
        }
        return offsetsToCommit;
    }

    @Override
    public void stop() {
        try {
            this.s3SinkTask.stop();
        } catch (Exception e) {
            log.error(
                    "Failed to stop S3SinkTask. Exception type: {}",
                    e.getClass().getName(),
                    SafeExceptionTrace.of(e));
        }
        try {
            if (this.connection != null) {
                this.connection.close();
                this.connection = null;
            }
        } catch (SQLException e) {
            throw new ConnectException(e);
        }
    }

    @Override
    public String version() {
        return DatabricksDeltaLakeSinkConnector.getVersion();
    }

    private void runIfDebugLog(Runnable runnable) {
        if (log.isDebugEnabled()) {
            runnable.run();
        }
    }

    private void retryRunDeltaLakeOperation(Runnable deltaLakeOp) {
        RetryUtil.exponentialBackoffRetry(
                deltaLakeOp, this::shouldRetryDeltaLakeOperation, 4, 200L);
    }

    boolean shouldRetryDeltaLakeOperation(Throwable t) {
        SQLException se;
        if (!(t instanceof ConnectException)) {
            return false;
        }
        ConnectException ce = (ConnectException) t;
        if (!(ce.getCause() instanceof SQLException)) {
            return false;
        }
        Throwable cause = se = (SQLException) ce.getCause();
        for (int depth = 0; cause != null && depth < 10; ++depth, cause = cause.getCause()) {
            if (cause.getClass().getSimpleName().equals(RETRYABLE_CONNECTION_EXCEPTION)) {
                return true;
            }
            String message = cause.getMessage();
            if (message == null) continue;
            if (message.contains(RETRYABLE_CONNECTION_EXCEPTION)) {
                return true;
            }
            for (List<String> marker : RETRYABLE_DELTA_LAKE_MESSAGE_MARKERS) {
                if (!marker.stream().allMatch(message::contains)) continue;
                return true;
            }
        }
        return false;
    }

    static class TopicPartitionsFilesSQL {
        private final String topic;
        private final Map<TopicPartition, List<S3File>> topicPartitionsS3Files;
        private final String sqlQuery;

        public TopicPartitionsFilesSQL(
                String topic,
                Map<TopicPartition, List<S3File>> topicPartitionsS3Files,
                String sqlQuery) {
            this.topic = topic;
            this.topicPartitionsS3Files = topicPartitionsS3Files;
            this.sqlQuery = sqlQuery;
        }

        public String getTopic() {
            return this.topic;
        }

        public Map<TopicPartition, List<S3File>> getTopicPartitionsS3Files() {
            return this.topicPartitionsS3Files;
        }

        public String getSqlQuery() {
            return this.sqlQuery;
        }
    }

    public static class S3File implements Comparable<S3File> {
        private final String name;
        private final String topic;
        private final int partition;
        private final long endOffset;

        public S3File(String name, String topic, int partition, long endOffset) {
            this.name = name;
            this.topic = topic;
            this.partition = partition;
            this.endOffset = endOffset;
        }

        public String name() {
            return this.name;
        }

        public String topic() {
            return this.topic;
        }

        public int partition() {
            return this.partition;
        }

        public long endOffset() {
            return this.endOffset;
        }

        @Override
        public int compareTo(S3File obj) {
            return Long.compare(this.endOffset, obj.endOffset);
        }

        public boolean equals(Object obj) {
            if (obj == null || this.getClass() != obj.getClass()) {
                return false;
            }
            S3File that = (S3File) obj;
            return Objects.equals(this.name, that.name)
                    && Objects.equals(this.topic, that.topic)
                    && this.partition == that.partition
                    && this.endOffset == that.endOffset;
        }

        public int hashCode() {
            return Objects.hash(this.name, this.topic, this.partition, this.endOffset);
        }

        public String toString() {
            return this.name;
        }
    }
}

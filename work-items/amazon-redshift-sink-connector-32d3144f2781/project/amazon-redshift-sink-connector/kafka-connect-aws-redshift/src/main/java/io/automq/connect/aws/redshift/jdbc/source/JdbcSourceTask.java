package io.automq.connect.aws.redshift.jdbc.source;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialects;
import io.automq.connect.aws.redshift.jdbc.util.CachedConnectionProvider;
import io.automq.connect.aws.redshift.jdbc.util.ColumnDefinition;
import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.RecordQueue;
import io.automq.connect.aws.redshift.jdbc.util.TableCollectionUtils;
import io.automq.connect.aws.redshift.jdbc.util.TableId;
import io.automq.connect.aws.redshift.jdbc.util.Version;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TimeZone;
import java.util.stream.Collectors;

public class JdbcSourceTask extends SourceTask {
    private static final Logger log = LoggerFactory.getLogger(JdbcSourceTask.class);
    private Time time;
    private JdbcSourceTaskConfig config;
    private DatabaseDialect dialect;
    CachedConnectionProvider cachedConnectionProvider;
    PriorityQueue<TableQuerier> tableQueue = new PriorityQueue<>();
    protected RecordQueue<SourceRecord> engine;
    private TableQuerierProcessor tableQuerierProcessor;
    private final Map<String, String> tableToIncrCol = new HashMap<>();
    private final Map<String, List<String>> tableToTsCols = new HashMap<>();

    public JdbcSourceTask() {
        this.time = Time.SYSTEM;
    }

    public JdbcSourceTask(Time time) {
        this.time = time;
    }

    public String version() {
        return Version.getVersion();
    }

    public void start(Map<String, String> properties) {
        log.info("Starting JDBC source task");

        try {
            this.config = new JdbcSourceTaskConfig(properties);
        } catch (ConfigException failure) {
            throw new ConfigException(
                "Couldn't start JdbcSourceTask due to configuration error", failure);
        }

        List<String> tables = this.config.getList("tables");
        Boolean tablesFetched = this.config.getBoolean("tables.fetched");
        String query = this.config.getString("query");
        List<String> tableType = this.config.getList("table.types");
        if (tables.isEmpty() && query.isEmpty()) {
            if (!tablesFetched) {
                log.info("Started JDBC source task. Waiting for DB tables to be fetched.");
            } else {
                throw new ConfigException(
                    "Task is being killed because it was not assigned a table nor a query to"
                        + " execute. If run in table mode please make sure that the tables"
                        + " exist on the database. If the table does exist on the database, we"
                        + " recommend using the fully qualified table name.");
            }
        } else if (!tables.isEmpty() && !query.isEmpty()) {
            throw new ConfigException(
                "Invalid configuration: a JdbcSourceTask cannot have both a table and a query"
                    + " assigned to it");
        } else {
            String url = this.config.getString("connection.url");
            int maxConnAttempts = this.config.getInt("connection.attempts");
            long retryBackoff = this.config.getLong("connection.backoff.ms");
            String dialectName = this.config.getString("dialect.name");
            if (dialectName != null && !dialectName.trim().isEmpty()) {
                this.dialect = DatabaseDialects.create(dialectName, this.config);
            } else {
                log.info(
                    "Finding the database dialect that is best fit for the provided JDBC URL.");
                this.dialect = DatabaseDialects.findBestFor(url, this.config);
            }

            log.info("Using JDBC dialect {}", this.dialect.name());
            this.cachedConnectionProvider = this.connectionProvider(maxConnAttempts, retryBackoff);
            this.dialect.setConnectionIsolationMode(
                this.cachedConnectionProvider.getConnection(),
                JdbcSourceConnectorConfig.TransactionIsolationMode.valueOf(
                    this.config.getString("transaction.isolation.mode")));
            TableQuerier.QueryMode queryMode =
                !query.isEmpty() ? TableQuerier.QueryMode.QUERY : TableQuerier.QueryMode.TABLE;
            List<String> tablesOrQuery =
                queryMode == TableQuerier.QueryMode.QUERY
                    ? Collections.singletonList(query)
                    : tables;
            String mode = this.config.getString("mode");
            Map<String, List<Map<String, String>>> partitionsByTableFqn = new HashMap<>();
            Map<Map<String, String>, Map<String, Object>> offsets = null;
            if (mode.equals("incrementing")
                || mode.equals("timestamp")
                || mode.equals("timestamp+incrementing")) {
                List<Map<String, String>> partitions = new ArrayList<>(tables.size());
                switch (queryMode) {
                    case TABLE:
                        log.trace("Starting in TABLE mode");

                        for (String table : tables) {
                            List<Map<String, String>> tablePartitions =
                                this.possibleTablePartitions(table);
                            partitions.addAll(tablePartitions);
                            partitionsByTableFqn.put(table, tablePartitions);
                        }
                        break;
                    case QUERY:
                        log.trace("Starting in QUERY mode");
                        partitions.add(Collections.singletonMap("query", "query"));
                        break;
                    default:
                        throw new ConfigException("Unknown query mode: " + queryMode);
                }

                offsets = this.context.offsetStorageReader().offsets(partitions);
                log.trace("The partition offsets are {}", offsets);
            }

            List<String> timestampColumnMappings = this.config.timestampColumnMapping();
            List<String> incrementingColumnMappings = this.config.incrementingColumnMapping();
            if (this.config.modeUsesTimestampColumn() && !timestampColumnMappings.isEmpty()) {
                List<TableId> tableIds =
                    tables.stream()
                        .map(this.dialect::parseTableIdentifier)
                        .collect(Collectors.toList());
                TableCollectionUtils.validateEachTableMatchesExactlyOneRegex(
                    this.config.timestampColMappingRegexes(),
                    tableIds,
                    TableId::toUnquotedString,
                    problem -> {
                        throw new ConnectException(
                            "Error while validating timestamp column mappings: " + problem);
                        });
                this.populateTableToTsColsMap();
            }

            if (this.config.modeUsesIncrementingColumn() && !incrementingColumnMappings.isEmpty()) {
                List<TableId> tableIds =
                    tables.stream()
                        .map(this.dialect::parseTableIdentifier)
                        .collect(Collectors.toList());
                TableCollectionUtils.validateEachTableMatchesExactlyOneRegex(
                    this.config.incrementingColMappingRegexes(),
                    tableIds,
                    TableId::toUnquotedString,
                    problem -> {
                        throw new ConnectException(
                            "Error while validating incrementing column mappings: "
                                + problem);
                        });
                this.populateTableToIncrementingColMap();
            }

            Long timestampDelayInterval = this.config.getLong("timestamp.delay.interval.ms");
            boolean validateNonNulls = this.config.getBoolean("validate.non.null");
            ZoneId zoneId = this.config.zoneId();
            String suffix = this.config.getString("query.suffix").trim();
            if (queryMode.equals(TableQuerier.QueryMode.TABLE)) {
                this.validateColumnsExist(
                    mode,
                    this.getIncrementingColumn(tables.get(0)),
                    this.getTimestampColumns(tables.get(0)),
                    tables.get(0),
                    tableType);
            }

            for (String tableOrQuery : tablesOrQuery) {
                String incrementingColumn = this.getIncrementingColumn(tableOrQuery);
                List<String> timestampColumns = this.getTimestampColumns(tableOrQuery);
                log.trace("Task executing in {} mode", queryMode);
                List<Map<String, String>> tablePartitionsToCheck;
                switch (queryMode) {
                    case TABLE:
                        if (validateNonNulls) {
                            this.validateNonNullable(
                                mode,
                                tableOrQuery,
                                incrementingColumn,
                                timestampColumns,
                                tableType);
                        }

                        tablePartitionsToCheck = partitionsByTableFqn.get(tableOrQuery);
                        break;
                    case QUERY:
                        Map<String, String> partition = Collections.singletonMap("query", "query");
                        tablePartitionsToCheck = Collections.singletonList(partition);
                        break;
                    default:
                        throw new ConfigException("Unexpected query mode: " + queryMode);
                }

                Map<String, Object> offset = null;
                if (offsets != null) {
                    for (Map<String, String> toCheckPartition : tablePartitionsToCheck) {
                        offset = offsets.get(toCheckPartition);
                        if (offset != null) {
                            log.info("Found offset {} for partition {}", offset, toCheckPartition);
                            break;
                        }
                    }
                }

                offset = this.computeInitialOffset(tableOrQuery, offset, zoneId);
                String topicPrefix = this.config.topicPrefix();
                JdbcSourceConnectorConfig.TimestampGranularity timestampGranularity =
                    JdbcSourceConnectorConfig.TimestampGranularity.get(this.config);
                if (mode.equals("bulk")) {
                    this.tableQueue.add(
                        new BulkTableQuerier(
                            this.dialect, queryMode, tableOrQuery, topicPrefix, suffix));
                } else if (mode.equals("incrementing")) {
                    this.tableQueue.add(
                        new TimestampIncrementingTableQuerier(
                            this.dialect,
                            queryMode,
                            tableOrQuery,
                            topicPrefix,
                            null,
                            incrementingColumn,
                            offset,
                            timestampDelayInterval,
                            zoneId,
                            suffix,
                            timestampGranularity));
                } else if (mode.equals("timestamp")) {
                    this.tableQueue.add(
                        new TimestampTableQuerier(
                            this.dialect,
                            queryMode,
                            tableOrQuery,
                            topicPrefix,
                            timestampColumns,
                            offset,
                            timestampDelayInterval,
                            zoneId,
                            suffix,
                            timestampGranularity));
                } else if (mode.endsWith("timestamp+incrementing")) {
                    this.tableQueue.add(
                        new TimestampIncrementingTableQuerier(
                            this.dialect,
                            queryMode,
                            tableOrQuery,
                            topicPrefix,
                            timestampColumns,
                            incrementingColumn,
                            offset,
                            timestampDelayInterval,
                            zoneId,
                            suffix,
                            timestampGranularity));
                }
            }

            if (!this.tableQueue.isEmpty()) {
                this.startTableQuerierProcessor();
            }

            log.info("Started JDBC source task");
        }
    }

    private void startTableQuerierProcessor() {
        this.initEngine();
        this.tableQuerierProcessor =
            new TableQuerierProcessor(
                this.config,
                this.time,
                this.tableQueue,
                this.cachedConnectionProvider,
                this.dialect);
        this.engine.submit(
            "Table Querier Processor",
            "tableQuerierProcessor",
            this.tableQuerierProcessor::process);
    }

    private void initEngine() {
        RecordQueue.Builder<SourceRecord> builder =
            RecordQueue.<SourceRecord>builder()
                .maxBatchSize(this.config.maxBatchSize())
                .maxQueueSize(this.config.maxBufferSize())
                .maxPollLinger(this.config.pollLingerMs())
                .maxExecutorThreads(1)
                .clock(this.time);
        this.engine = builder.build();
    }

    private void validateColumnsExist(
        String mode,
        String incrementingColumn,
        List<String> timestampColumns,
        String table,
        List<String> tableType) {
        try {
            Connection conn = this.cachedConnectionProvider.getConnection();
            boolean autoCommit = conn.getAutoCommit();

            try {
                log.info("Validating columns exist for table: {}", table);
                conn.setAutoCommit(true);
                Map<ColumnId, ColumnDefinition> defnsById =
                    this.describeColumnsForTables(conn, table, tableType);
                Set<String> columnNames =
                    defnsById.keySet().stream()
                        .map(ColumnId::name)
                        .map(String::toLowerCase)
                        .collect(Collectors.toSet());
                if ((mode.equals("incrementing") || mode.equals("timestamp+incrementing"))
                    && !incrementingColumn.isEmpty()
                    && !columnNames.contains(
                        incrementingColumn.toLowerCase(Locale.getDefault()))) {
                    throw new ConfigException(
                        "Incrementing column: "
                            + incrementingColumn
                            + " does not exist in table '"
                            + table
                            + "'");
                }

                if ((mode.equals("timestamp") || mode.equals("timestamp+incrementing"))
                    && !timestampColumns.isEmpty()) {
                    Set<String> missingTsColumns =
                        timestampColumns.stream()
                            .filter(
                                tsColumn ->
                                    !columnNames.contains(
                                        tsColumn.toLowerCase(
                                            Locale.getDefault())))
                            .collect(Collectors.toSet());
                    if (!missingTsColumns.isEmpty()) {
                        throw new ConfigException(
                            "Timestamp columns: "
                                + String.join(", ", missingTsColumns)
                                + " do not exist in table '"
                                + table
                                + "'");
                    }
                }
            } finally {
                conn.setAutoCommit(autoCommit);
            }
        } catch (SQLException failure) {
            throw new ConnectException(
                "Failed trying to validate that columns used for offsets exist", failure);
        }
    }

    protected CachedConnectionProvider connectionProvider(int maxConnAttempts, long retryBackoff) {
        return new CachedConnectionProvider(this.dialect, maxConnAttempts, retryBackoff) {
            @Override
            protected void onConnect(Connection connection) throws SQLException {
                super.onConnect(connection);
                connection.setAutoCommit(false);
            }
        };
    }

    private List<Map<String, String>> possibleTablePartitions(String table) {
        TableId tableId = this.dialect.parseTableIdentifier(table);
        return Arrays.asList(
            OffsetProtocols.sourcePartitionForProtocolV1(tableId),
            OffsetProtocols.sourcePartitionForProtocolV0(tableId));
    }

    protected Map<String, Object> computeInitialOffset(
        String tableOrQuery, Map<String, Object> partitionOffset, ZoneId zoneId) {
        if (partitionOffset != null) {
            log.info("Partition offset for '{}' is not null. Using existing offset.", tableOrQuery);
            return partitionOffset;
        } else {
            log.info("Partition offset for '{}' is null. Computing initial offset.", tableOrQuery);
            Map<String, Object> initialPartitionOffset = null;
            Long timestampInitial = this.config.getLong("timestamp.initial");
            if (timestampInitial != null) {
                if (timestampInitial == JdbcSourceConnectorConfig.TIMESTAMP_INITIAL_CURRENT) {
                    try {
                        Connection con = this.cachedConnectionProvider.getConnection();
                        Calendar cal = Calendar.getInstance(TimeZone.getTimeZone(zoneId));
                        timestampInitial = this.dialect.currentTimeOnDB(con, cal).getTime();
                    } catch (SQLException failure) {
                        throw new ConnectException(
                            "Error while getting initial timestamp from database", failure);
                    }
                }

                initialPartitionOffset = new HashMap<>();
                initialPartitionOffset.put("timestamp", timestampInitial);
                log.info(
                    "No offsets found for '{}', so using configured timestamp {}",
                    tableOrQuery,
                    timestampInitial);
            }

            return initialPartitionOffset;
        }
    }

    public void stop() throws ConnectException {
        log.info("Stopping JDBC source task");
        if (this.engine != null) {
            try {
                this.engine.stop();

                try {
                    boolean gracefulStop =
                        this.engine.awaitTermination(
                            Duration.ofSeconds(
                                this.config
                                    .getInt("engine.shutdown.timeout")
                                    .intValue()));
                    if (!gracefulStop) {
                        log.warn("Could not shut down the engine gracefully in time.");
                    }
                } catch (InterruptedException ignored) {
                    Thread.interrupted();
                    log.debug("Interrupted while waiting for the task's queue to shut down");
                }
            } finally {
                this.engine = null;
            }
        }

        if (this.tableQuerierProcessor != null) {
            this.tableQuerierProcessor.shutdown();
        }

        this.closeResources();
    }

    protected void closeResources() {
        log.info("Closing resources for JDBC source task");

        try {
            if (this.cachedConnectionProvider != null) {
                this.cachedConnectionProvider.close(true);
            }
        } catch (Throwable failure) {
            log.warn("Error while closing the connections", failure);
        } finally {
            this.cachedConnectionProvider = null;

            try {
                if (this.dialect != null) {
                    this.dialect.close();
                }
            } catch (Throwable failure) {
                log.warn("Error while closing the {} dialect: ", this.dialect.name(), failure);
            } finally {
                this.dialect = null;
            }
        }
    }

    public List<SourceRecord> poll() throws InterruptedException {
        if (this.engine == null) {
            this.time.sleep(this.config.pollLingerMs().toMillis());
            return null;
        } else {
            List<SourceRecord> results = this.engine.poll();
            if (log.isTraceEnabled() && results != null && !results.isEmpty()) {
                SourceRecord lastRecord = results.get(results.size() - 1);
                Map<String, ?> lastOffset = lastRecord.sourceOffset();
                if (lastOffset != null) {
                    log.trace(
                        "Offset of last polled record: {}",
                        lastOffset.entrySet().stream()
                            .map(
                                k ->
                                    k.getKey().toString()
                                        + " : "
                                        + k.getValue().toString())
                            .collect(Collectors.joining(", ")));
                }
            }

            return results;
        }
    }

    private Map<ColumnId, ColumnDefinition> describeColumnsForTables(
        Connection conn, String table, List<String> tableType) throws SQLException {
        Map<ColumnId, ColumnDefinition> defnsById = this.dialect.describeColumns(conn, table, null);
        if (tableType.stream().anyMatch("SYNONYM"::equalsIgnoreCase) && defnsById.isEmpty()) {
            String actualTable = this.dialect.resolveSynonym(conn, table);
            log.debug("Resolved synonym {} to base table {}", table, actualTable);
            if (actualTable == null) {
                throw new ConfigException("Could not resolve base table for synonym: " + table);
            }

            defnsById = this.dialect.describeColumns(conn, actualTable, null);
        }

        return defnsById;
    }

    private void validateNonNullable(
        String incrementalMode,
        String table,
        String incrementingColumn,
        List<String> timestampColumns,
        List<String> tableType) {
        log.info("Validating non-nullable fields for table: {}", table);

        try {
            Set<String> lowercaseTsColumns = new HashSet<>();

            for (String timestampColumn : timestampColumns) {
                lowercaseTsColumns.add(timestampColumn.toLowerCase(Locale.getDefault()));
            }

            boolean incrementingOptional = false;
            boolean atLeastOneTimestampNotOptional = false;
            Connection conn = this.cachedConnectionProvider.getConnection();
            boolean autoCommit = conn.getAutoCommit();

            try {
                conn.setAutoCommit(true);
                Map<ColumnId, ColumnDefinition> defnsById =
                    this.describeColumnsForTables(conn, table, tableType);

                for (ColumnDefinition defn : defnsById.values()) {
                    String columnName = defn.id().name();
                    if (columnName.equalsIgnoreCase(incrementingColumn)) {
                        incrementingOptional = defn.isOptional();
                    } else if (lowercaseTsColumns.contains(
                            columnName.toLowerCase(Locale.getDefault()))
                        && !defn.isOptional()) {
                        atLeastOneTimestampNotOptional = true;
                    }
                }
            } finally {
                conn.setAutoCommit(autoCommit);
            }

            if ((incrementalMode.equals("incrementing")
                    || incrementalMode.equals("timestamp+incrementing"))
                && incrementingOptional) {
                throw new ConnectException(
                    "Cannot make incremental queries using incrementing column "
                        + incrementingColumn
                        + " on "
                        + table
                        + " because this column is nullable.");
            } else if ((incrementalMode.equals("timestamp")
                    || incrementalMode.equals("timestamp+incrementing"))
                && !atLeastOneTimestampNotOptional) {
                throw new ConnectException(
                    "Cannot make incremental queries using timestamp columns "
                        + String.join(",", timestampColumns)
                        + " on "
                        + table
                        + " because all of these columns are nullable.");
            }
        } catch (SQLException failure) {
            throw new ConnectException(
                "Failed trying to validate that columns used for offsets are NOT NULL",
                failure);
        }
    }

    void populateTableToIncrementingColMap() {
        List<String> tables = this.config.getList("tables");
        List<String> tableRegexToIncrCols = this.config.incrementingColumnMapping();

        for (String table : tables) {
            TableId tableId = this.dialect.parseTableIdentifier(table);
            String unquotedTableString = tableId.toUnquotedString();

            for (String tableRegexToIncrCol : tableRegexToIncrCols) {
                String[] tableAndIncrCol = tableRegexToIncrCol.split(":", 2);
                if (unquotedTableString.matches(tableAndIncrCol[0].trim())) {
                    this.tableToIncrCol.put(table, tableAndIncrCol[1].trim());
                    break;
                }
            }
        }
    }

    void populateTableToTsColsMap() {
        List<String> tables = this.config.getList("tables");
        List<String> tableRegexToTsCols = this.config.timestampColumnMapping();
        if (!tableRegexToTsCols.isEmpty()) {
            for (String table : tables) {
                TableId tableId = this.dialect.parseTableIdentifier(table);
                String unquotedTableString = tableId.toUnquotedString();

                for (String tableRegexToTsCol : tableRegexToTsCols) {
                    String[] tableAndTsCols = tableRegexToTsCol.split(":", 2);
                    if (unquotedTableString.matches(tableAndTsCols[0].trim())) {
                        String columnsString = tableAndTsCols[1].trim();
                        String columnsContent =
                            columnsString.substring(1, columnsString.length() - 1);
                        this.tableToTsCols.put(table, Arrays.asList(columnsContent.split("\\|")));
                        break;
                    }
                }
            }
        }
    }

    private String getIncrementingColumn(String table) {
        if (!this.config.tableIncludeListRegexes().isEmpty()) {
            return this.tableToIncrCol.get(table) != null ? this.tableToIncrCol.get(table) : "";
        } else {
            return this.config.getString("incrementing.column.name");
        }
    }

    private List<String> getTimestampColumns(String table) {
        if (!this.config.tableIncludeListRegexes().isEmpty()) {
            return this.tableToTsCols.get(table) != null
                ? this.tableToTsCols.get(table)
                : Collections.emptyList();
        } else {
            return this.config.getList("timestamp.column.name");
        }
    }
}

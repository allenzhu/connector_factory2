package io.automq.connect.aws.redshift.jdbc.dialect;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.sink.PreparedStatementBinder;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.FieldsMetadata;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SchemaPair;
import io.automq.connect.aws.redshift.jdbc.sink.metadata.SinkRecordField;
import io.automq.connect.aws.redshift.jdbc.source.ColumnMapping;
import io.automq.connect.aws.redshift.jdbc.source.JdbcSourceConnectorConfig;
import io.automq.connect.aws.redshift.jdbc.source.JdbcSourceTaskConfig;
import io.automq.connect.aws.redshift.jdbc.source.TimestampIncrementingCriteria;
import io.automq.connect.aws.redshift.jdbc.util.ColumnDefinition;
import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.DateCalendarSystem;
import io.automq.connect.aws.redshift.jdbc.util.DateTimeUtils;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.IdentifierRules;
import io.automq.connect.aws.redshift.jdbc.util.JdbcCredentials;
import io.automq.connect.aws.redshift.jdbc.util.JdbcCredentialsProvider;
import io.automq.connect.aws.redshift.jdbc.util.JdbcDriverInfo;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;
import io.automq.connect.aws.redshift.jdbc.util.QuoteMethod;
import io.automq.connect.aws.redshift.jdbc.util.StringUtils;
import io.automq.connect.aws.redshift.jdbc.util.TableDefinition;
import io.automq.connect.aws.redshift.jdbc.util.TableId;
import io.automq.connect.aws.redshift.jdbc.util.TableType;

import org.apache.kafka.common.Configurable;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Schema.Type;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URL;
import java.nio.ByteBuffer;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLXML;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class GenericDatabaseDialect implements DatabaseDialect {
    protected static final int NUMERIC_TYPE_SCALE_LOW = -84;
    protected static final int NUMERIC_TYPE_SCALE_HIGH = 127;
    protected static final int NUMERIC_TYPE_SCALE_UNSET = -127;
    private static final int MAX_INTEGER_TYPE_PRECISION = 18;
    private static final String PRECISION_FIELD = "connect.decimal.precision";
    private final JdbcCredentialsProvider jdbcCredentialsProvider;
    private static final Logger glog = LoggerFactory.getLogger(GenericDatabaseDialect.class);
    @Deprecated protected final Logger log = LoggerFactory.getLogger(GenericDatabaseDialect.class);
    protected final AbstractConfig config;
    protected final JdbcSourceConnectorConfig.NumericMapping mapNumerics;
    protected String catalogPattern;
    protected final String schemaPattern;
    protected final Set<String> tableTypes;
    protected final String jdbcUrl;
    protected final DatabaseDialectProvider.JdbcUrlInfo jdbcUrlInfo;
    protected final QuoteMethod quoteSqlIdentifiers;
    private final IdentifierRules defaultIdentifierRules;
    private final AtomicReference<IdentifierRules> identifierRules = new AtomicReference<>();
    private final Queue<Connection> connections = new ConcurrentLinkedQueue<>();
    private volatile JdbcDriverInfo jdbcDriverInfo;
    private final int batchMaxRows;
    private final ZoneId zoneId;
    private final JdbcSinkConfig.TimestampPrecisionMode timestampPrecisionMode;
    private final Set<String> timestampFieldsList;
    private final ZoneId dateTimeZoneId;
    private final JdbcSourceConnectorConfig.TimestampGranularity tsGranularity;
    private final DateCalendarSystem dateCalendarSystem;

    public GenericDatabaseDialect(AbstractConfig config) {
        this(config, IdentifierRules.DEFAULT);
    }

    protected GenericDatabaseDialect(
        AbstractConfig config, IdentifierRules defaultIdentifierRules) {
        this.config = config;
        this.defaultIdentifierRules = defaultIdentifierRules;
        this.jdbcUrl = config.getString("connection.url");
        this.jdbcUrlInfo = DatabaseDialects.extractJdbcUrlInfo(this.jdbcUrl);
        this.jdbcCredentialsProvider = this.getJdbcCredentialsProvider(config);
        if (config instanceof JdbcSinkConfig) {
            JdbcSinkConfig sinkConfig = (JdbcSinkConfig) config;
            this.catalogPattern = JdbcSourceTaskConfig.CATALOG_PATTERN_DEFAULT;
            this.schemaPattern = JdbcSourceTaskConfig.SCHEMA_PATTERN_DEFAULT;
            this.tableTypes = sinkConfig.tableTypeNames();
            this.quoteSqlIdentifiers = QuoteMethod.get(config.getString("quote.sql.identifiers"));
            this.timestampPrecisionMode = sinkConfig.timestampPrecisionMode;
            this.timestampFieldsList = sinkConfig.timestampFieldsList;
        } else {
            this.catalogPattern = config.getString("catalog.pattern");
            this.schemaPattern = config.getString("schema.pattern");
            this.tableTypes = new HashSet<>(config.getList("table.types"));
            this.quoteSqlIdentifiers = QuoteMethod.get(config.getString("quote.sql.identifiers"));
            this.timestampPrecisionMode = null;
            this.timestampFieldsList = null;
        }

        if (config instanceof JdbcSourceConnectorConfig) {
            this.mapNumerics = ((JdbcSourceConnectorConfig) config).numericMapping();
            this.batchMaxRows = config.getInt("batch.max.rows");
        } else {
            this.mapNumerics = JdbcSourceConnectorConfig.NumericMapping.NONE;
            this.batchMaxRows = 0;
        }

        if (config instanceof JdbcSourceConnectorConfig) {
            this.zoneId = ((JdbcSourceConnectorConfig) config).zoneId();
            this.dateTimeZoneId = ZoneOffset.UTC;
        } else {
            this.zoneId = ((JdbcSinkConfig) config).zoneId;
            this.dateTimeZoneId = ((JdbcSinkConfig) config).dateTimeZoneId;
        }

        if (config instanceof JdbcSourceConnectorConfig) {
            this.tsGranularity =
                JdbcSourceConnectorConfig.TimestampGranularity.get(
                    (JdbcSourceConnectorConfig) config);
            this.dateCalendarSystem = ((JdbcSourceConnectorConfig) config).getDateCalendarSystem();
        } else {
            this.tsGranularity = JdbcSourceConnectorConfig.TimestampGranularity.CONNECT_LOGICAL;
            this.dateCalendarSystem = ((JdbcSinkConfig) config).dateCalendarSystem;
        }
    }

    @Override
    public String name() {
        return this.getClass().getSimpleName().replace("DatabaseDialect", "");
    }

    protected ZoneId zoneId() {
        return this.zoneId;
    }

    @Override
    public Connection getConnection() throws SQLException {
        JdbcCredentials jdbcCredentials = this.jdbcCredentialsProvider.getJdbcCredentials();
        Properties properties = new Properties();
        if (jdbcCredentials.getUsername() != null) {
            properties.setProperty("user", jdbcCredentials.getUsername());
        }

        if (jdbcCredentials.getPassword() != null) {
            properties.setProperty("password", jdbcCredentials.getPassword());
        }

        properties = this.addConnectionProperties(properties);
        DriverManager.setLoginTimeout(40);
        Connection connection = DriverManager.getConnection(this.jdbcUrl, properties);
        if (this.jdbcDriverInfo == null) {
            this.jdbcDriverInfo = this.createJdbcDriverInfo(connection);
        }

        this.connections.add(connection);
        return connection;
    }

    @Override
    public void close() {
        Connection conn;
        while ((conn = this.connections.poll()) != null) {
            try {
                conn.close();
            } catch (Throwable failure) {
                glog.warn("Error closing connection for dialect {}", name(), LogUtil.redactSensitiveData(failure));
            }
        }
    }

    @Override
    public boolean isConnectionValid(Connection connection, int timeout) throws SQLException {
        if (this.jdbcDriverInfo().jdbcMajorVersion() >= 4) {
            return connection.isValid(timeout);
        } else {
            String query = this.checkConnectionQuery();
            if (query != null) {
                try (Statement statement = connection.createStatement()) {
                    if (statement.execute(query)) {
                        ResultSet rs = null;

                        try {
                            rs = statement.getResultSet();
                        } finally {
                            if (rs != null) {
                                rs.close();
                            }
                        }
                    }
                }
            }

            return true;
        }
    }

    protected String checkConnectionQuery() {
        return "SELECT 1";
    }

    protected JdbcDriverInfo jdbcDriverInfo() {
        if (this.jdbcDriverInfo == null) {
            try (Connection connection = this.getConnection()) {
                this.jdbcDriverInfo = this.createJdbcDriverInfo(connection);
            } catch (SQLException failure) {
                throw new ConnectException(
                    "Unable to get JDBC driver information", LogUtil.redactSensitiveData(failure));
            }
        }

        return this.jdbcDriverInfo;
    }

    protected JdbcDriverInfo createJdbcDriverInfo(Connection connection) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        return new JdbcDriverInfo(
            metadata.getJDBCMajorVersion(),
            metadata.getJDBCMinorVersion(),
            metadata.getDriverName(),
            metadata.getDatabaseProductName(),
            metadata.getDatabaseProductVersion());
    }

    protected Properties addConnectionProperties(Properties properties) {
        Set<String> configKeys = this.config.values().keySet();
        this.config
            .originalsWithPrefix("connection.")
            .forEach(
                (k, v) -> {
                    if (!configKeys.contains("connection." + k)) {
                        properties.put(k, v);
                    }
                });
        return properties;
    }

    @Override
    public PreparedStatement createPreparedStatement(Connection db, String query)
        throws SQLException {
        glog.trace("Creating a PreparedStatement");
        PreparedStatement stmt = db.prepareStatement(query);
        this.initializePreparedStatement(stmt);
        return stmt;
    }

    protected void initializePreparedStatement(PreparedStatement stmt) throws SQLException {
        if (this.batchMaxRows > 0) {
            stmt.setFetchSize(this.batchMaxRows);
        }
    }

    @Override
    public TableId parseTableIdentifier(String fqn) {
        List<String> parts = this.identifierRules().parseQualifiedIdentifier(fqn);
        if (parts.isEmpty()) {
            throw new IllegalArgumentException("Invalid fully qualified name: '" + fqn + "'");
        } else if (parts.size() == 1) {
            return new TableId(null, null, parts.get(0));
        } else if (parts.size() == 3) {
            return new TableId(parts.get(0), parts.get(1), parts.get(2));
        } else {
            assert parts.size() >= 2;

            return this.useCatalog()
                ? new TableId(parts.get(0), null, parts.get(1))
                : new TableId(null, parts.get(0), parts.get(1));
        }
    }

    protected boolean useCatalog() {
        return false;
    }

    @Override
    public List<TableId> tableIds(Connection conn) throws SQLException {
        DatabaseMetaData metadata = conn.getMetaData();
        String[] tableTypes = this.tableTypes(metadata, this.tableTypes);
        String tableTypeDisplay = this.displayableTableTypes(tableTypes, ", ");
        glog.debug("Using {} dialect to get {}", this, tableTypeDisplay);

        try (ResultSet rs =
            metadata.getTables(this.catalogPattern(), this.schemaPattern(), "%", tableTypes)) {
            List<TableId> tableIds = new ArrayList<>();

            while (rs.next()) {
                String catalogName = rs.getString(1);
                String schemaName = rs.getString(2);
                String tableName = rs.getString(3);
                TableId tableId = new TableId(catalogName, schemaName, tableName);
                if (this.includeTable(tableId)) {
                    tableIds.add(tableId);
                }
            }

            glog.debug(
                "Used {} dialect to find {} {}",
                new Object[]{this, tableIds.size(), tableTypeDisplay});
            return tableIds;
        }
    }

    protected String catalogPattern() {
        return this.catalogPattern;
    }

    protected String schemaPattern() {
        return this.schemaPattern;
    }

    protected boolean includeTable(TableId table) {
        return true;
    }

    protected String[] tableTypes(DatabaseMetaData metadata, Set<String> types)
        throws SQLException {
        glog.debug("Using {} dialect to check support for {}", this, types);
        Set<String> uppercaseTypes = new HashSet<>();

        for (String type : types) {
            if (type != null) {
                uppercaseTypes.add(type.toUpperCase(Locale.ROOT));
            }
        }

        Set<String> matchingTableTypes = new HashSet<>();

        try (ResultSet rs = metadata.getTableTypes()) {
            while (rs.next()) {
                String tableType = rs.getString(1);
                if (tableType != null) {
                    tableType = tableType.trim();
                    if (uppercaseTypes.contains(tableType.toUpperCase(Locale.ROOT))) {
                        matchingTableTypes.add(tableType);
                    }
                }
            }
        }

        String[] result = matchingTableTypes.toArray(new String[matchingTableTypes.size()]);
        glog.debug("Used {} dialect to find table types: {}", this, result);
        return result;
    }

    @Override
    public IdentifierRules identifierRules() {
        if (this.identifierRules.get() == null) {
            try (Connection connection = this.getConnection()) {
                DatabaseMetaData metaData = connection.getMetaData();
                String leadingQuoteStr = metaData.getIdentifierQuoteString();
                String trailingQuoteStr = leadingQuoteStr;
                String separator = metaData.getCatalogSeparator();
                if (leadingQuoteStr == null || leadingQuoteStr.isEmpty()) {
                    leadingQuoteStr = this.defaultIdentifierRules.leadingQuoteString();
                    trailingQuoteStr = this.defaultIdentifierRules.trailingQuoteString();
                }

                if (separator == null || separator.isEmpty()) {
                    separator = this.defaultIdentifierRules.identifierDelimiter();
                }

                this.identifierRules.set(
                    new IdentifierRules(separator, leadingQuoteStr, trailingQuoteStr));
            } catch (SQLException failure) {
                if (this.defaultIdentifierRules == null) {
                    throw new ConnectException(
                        "Unable to get identifier metadata", LogUtil.redactSensitiveData(failure));
                }

                this.identifierRules.set(this.defaultIdentifierRules);
                glog.warn(
                    "Using default identifier rules after a metadata error", LogUtil.redactSensitiveData(failure));
            }
        }

        return this.identifierRules.get();
    }

    @Override
    public ExpressionBuilder expressionBuilder() {
        return this.identifierRules()
            .expressionBuilder()
            .setQuoteIdentifiers(this.quoteSqlIdentifiers)
            .setStringLiteralEscaping(this.stringLiteralEscaping())
            .setExtraForbiddenUnquotedSequences(
                this.extraForbiddenUnquotedIdentifierSequences());
    }

    protected Collection<String> extraForbiddenUnquotedIdentifierSequences() {
        return Collections.emptyList();
    }

    protected ExpressionBuilder.StringLiteralEscaping stringLiteralEscaping() {
        return ExpressionBuilder.StringLiteralEscaping.STANDARD;
    }

    @Override
    public Timestamp currentTimeOnDB(Connection conn, Calendar cal)
        throws SQLException, ConnectException {
        String query = this.currentTimestampDatabaseQuery();

        assert query != null;

        assert !query.isEmpty();

        try (Statement stmt = conn.createStatement()) {
            glog.debug("executing query " + query + " to get current time from database");

            try (ResultSet rs = stmt.executeQuery(query)) {
                if (!rs.next()) {
                    throw new ConnectException(
                        "Unable to get current time from DB using "
                            + this
                            + " and query '"
                            + query
                            + "'");
                }

                return rs.getTimestamp(1, cal);
            }

        } catch (SQLException failure) {
            glog.error(
                "Failed to get current time using dialect {}",
                name(),
                LogUtil.redactSensitiveData(failure));
            throw failure;
        }
    }

    protected String currentTimestampDatabaseQuery() {
        return "SELECT CURRENT_TIMESTAMP";
    }

    @Override
    public boolean tableExists(Connection connection, TableId tableId) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String[] tableTypes = this.tableTypes(metadata, this.tableTypes);
        String tableTypeDisplay = this.displayableTableTypes(tableTypes, "/");
        glog.info(
            "Checking {} dialect for existence of {} {}",
            new Object[]{this, tableTypeDisplay, tableId});

        try (ResultSet rs =
            connection
                .getMetaData()
                .getTables(
                    tableId.catalogName(),
                    tableId.schemaName(),
                    tableId.tableName(),
                    tableTypes)) {
            boolean exists = rs.next();
            glog.info(
                "Using {} dialect {} {} {}",
                new Object[]{this, tableTypeDisplay, tableId, exists ? "present" : "absent"});
            return exists;
        }
    }

    @Override
    public void setConnectionIsolationMode(
        Connection connection,
        JdbcSourceConnectorConfig.TransactionIsolationMode transactionIsolationMode) {
        this.log.info("Setting connection isolation mode to: {}", transactionIsolationMode.name());
        if (transactionIsolationMode
            != JdbcSourceConnectorConfig.TransactionIsolationMode.DEFAULT) {
            int isolationMode =
                JdbcSourceConnectorConfig.TransactionIsolationMode.get(
                    transactionIsolationMode);

            try {
                DatabaseMetaData metadata = connection.getMetaData();
                if (!metadata.supportsTransactionIsolationLevel(isolationMode)) {
                    throw new ConfigException(
                        "Transaction Isolation level not supported by database");
                }

                connection.setTransactionIsolation(isolationMode);
            } catch (ConfigException | SQLException failure) {
                this.log.warn(
                    "Unable to set transaction isolation mode {}",
                    transactionIsolationMode,
                    LogUtil.redactSensitiveData(failure));
            }
        }
    }

    protected String displayableTableTypes(String[] types, String delim) {
        return Arrays.stream(types).sorted().collect(Collectors.joining(delim));
    }

    @Override
    public Map<ColumnId, ColumnDefinition> describeColumns(
        Connection connection, String tablePattern, String columnPattern) throws SQLException {
        TableId tableId = this.parseTableIdentifier(tablePattern);
        String catalog =
            tableId.catalogName() != null ? tableId.catalogName() : this.catalogPattern;
        String schema = tableId.schemaName() != null ? tableId.schemaName() : this.schemaPattern;
        return this.describeColumns(
            connection, catalog, schema, tableId.tableName(), columnPattern);
    }

    @Override
    public Map<ColumnId, ColumnDefinition> describeColumns(
        Connection connection,
        String catalogPattern,
        String schemaPattern,
        String tablePattern,
        String columnPattern)
        throws SQLException {
        glog.debug(
            "Querying {} dialect column metadata for catalog:{} schema:{} table:{}",
            new Object[]{this, catalogPattern, schemaPattern, tablePattern});
        Set<ColumnId> pkColumns =
            this.primaryKeyColumns(connection, catalogPattern, schemaPattern, tablePattern);
        Map<ColumnId, ColumnDefinition> results = new HashMap<>();

        try (ResultSet rs =
            connection
                .getMetaData()
                .getColumns(catalogPattern, schemaPattern, tablePattern, columnPattern)) {
            int rsColumnCount = rs.getMetaData().getColumnCount();

            while (rs.next()) {
                String catalogName = rs.getString(1);
                String schemaName = rs.getString(2);
                String tableName = rs.getString(3);
                TableId tableId = new TableId(catalogName, schemaName, tableName);
                String columnName = rs.getString(4);
                ColumnId columnId = new ColumnId(tableId, columnName, null);
                int jdbcType = rs.getInt(5);
                String typeName = rs.getString(6);
                int precision = rs.getInt(7);
                int scale = rs.getInt(9);
                String typeClassName = null;
                int nullableValue = rs.getInt(11);
                ColumnDefinition.Nullability nullability;
                switch (nullableValue) {
                    case 0:
                        nullability = ColumnDefinition.Nullability.NOT_NULL;
                        break;
                    case 1:
                        nullability = ColumnDefinition.Nullability.NULL;
                        break;
                    case 2:
                    default:
                        nullability = ColumnDefinition.Nullability.UNKNOWN;
                }

                Boolean autoIncremented = null;
                if (rsColumnCount >= 23) {
                    String isAutoIncremented = rs.getString(23);
                    if ("yes".equalsIgnoreCase(isAutoIncremented)) {
                        autoIncremented = Boolean.TRUE;
                    } else if ("no".equalsIgnoreCase(isAutoIncremented)) {
                        autoIncremented = Boolean.FALSE;
                    }
                }

                Boolean signed = null;
                Boolean caseSensitive = null;
                Boolean searchable = null;
                Boolean currency = null;
                Integer displaySize = null;
                boolean isPrimaryKey = pkColumns.contains(columnId);
                if (isPrimaryKey) {
                    nullability = ColumnDefinition.Nullability.NOT_NULL;
                }

                ColumnDefinition defn =
                    this.columnDefinition(
                        rs,
                        columnId,
                        jdbcType,
                        typeName,
                        typeClassName,
                        nullability,
                        ColumnDefinition.Mutability.UNKNOWN,
                        precision,
                        scale,
                        signed,
                        displaySize,
                        autoIncremented,
                        caseSensitive,
                        searchable,
                        currency,
                        isPrimaryKey);
                results.put(columnId, defn);
            }

            return results;
        }
    }

    @Override
    public Map<ColumnId, ColumnDefinition> describeColumns(ResultSetMetaData rsMetadata)
        throws SQLException {
        Map<ColumnId, ColumnDefinition> result = new LinkedHashMap<>();

        for (int i = 1; i <= rsMetadata.getColumnCount(); i++) {
            ColumnDefinition defn = this.describeColumn(rsMetadata, i);
            result.put(defn.id(), defn);
        }

        return result;
    }

    protected ColumnDefinition describeColumn(ResultSetMetaData rsMetadata, int column)
        throws SQLException {
        String catalog = rsMetadata.getCatalogName(column);
        String schema = rsMetadata.getSchemaName(column);
        String tableName = rsMetadata.getTableName(column);
        TableId tableId = new TableId(catalog, schema, tableName);
        String name = rsMetadata.getColumnName(column);
        String alias = rsMetadata.getColumnLabel(column);
        ColumnId id = new ColumnId(tableId, name, alias);
        ColumnDefinition.Nullability nullability;
        switch (rsMetadata.isNullable(column)) {
            case 0:
                nullability = ColumnDefinition.Nullability.NOT_NULL;
                break;
            case 1:
                nullability = ColumnDefinition.Nullability.NULL;
                break;
            case 2:
            default:
                nullability = ColumnDefinition.Nullability.UNKNOWN;
        }

        ColumnDefinition.Mutability mutability = ColumnDefinition.Mutability.MAYBE_WRITABLE;
        if (rsMetadata.isReadOnly(column)) {
            mutability = ColumnDefinition.Mutability.READ_ONLY;
        } else if (rsMetadata.isWritable(column)) {
            mutability = ColumnDefinition.Mutability.MAYBE_WRITABLE;
        } else if (rsMetadata.isDefinitelyWritable(column)) {
            mutability = ColumnDefinition.Mutability.WRITABLE;
        }

        return new ColumnDefinition(
            id,
            rsMetadata.getColumnType(column),
            rsMetadata.getColumnTypeName(column),
            rsMetadata.getColumnClassName(column),
            nullability,
            mutability,
            rsMetadata.getPrecision(column),
            rsMetadata.getScale(column),
            rsMetadata.isSigned(column),
            rsMetadata.getColumnDisplaySize(column),
            rsMetadata.isAutoIncrement(column),
            rsMetadata.isCaseSensitive(column),
            rsMetadata.isSearchable(column),
            rsMetadata.isCurrency(column),
            false);
    }

    protected Set<ColumnId> primaryKeyColumns(
        Connection connection, String catalogPattern, String schemaPattern, String tablePattern)
        throws SQLException {
        Set<ColumnId> pkColumns = new HashSet<>();

        try (ResultSet rs =
            connection
                .getMetaData()
                .getPrimaryKeys(catalogPattern, schemaPattern, tablePattern)) {
            while (rs.next()) {
                String catalogName = rs.getString(1);
                String schemaName = rs.getString(2);
                String tableName = rs.getString(3);
                TableId tableId = new TableId(catalogName, schemaName, tableName);
                String colName = rs.getString(4);
                ColumnId columnId = new ColumnId(tableId, colName);
                pkColumns.add(columnId);
            }
        }

        return pkColumns;
    }

    @Override
    public Map<ColumnId, ColumnDefinition> describeColumnsByQuerying(Connection db, TableId tableId)
        throws SQLException {
        String queryStr = "SELECT * FROM {} LIMIT 1";
        String quotedName = this.expressionBuilder().append(tableId).toString();

        try (PreparedStatement stmt = db.prepareStatement(queryStr)) {
            stmt.setString(1, quotedName);

            try (ResultSet rs = stmt.executeQuery()) {
                ResultSetMetaData rsmd = rs.getMetaData();
                return this.describeColumns(rsmd);
            }
        }
    }

    @Override
    public TableDefinition describeTable(Connection connection, TableId tableId)
        throws SQLException {
        Map<ColumnId, ColumnDefinition> columnDefns =
            this.describeColumns(
                connection,
                tableId.catalogName(),
                tableId.schemaName(),
                tableId.tableName(),
                null);
        if (columnDefns.isEmpty()) {
            return null;
        } else {
            TableType tableType = this.tableTypeFor(connection, tableId);
            return new TableDefinition(tableId, columnDefns.values(), tableType);
        }
    }

    protected TableType tableTypeFor(Connection connection, TableId tableId) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String[] tableTypes = this.tableTypes(metadata, this.tableTypes);
        String tableTypeDisplay = this.displayableTableTypes(tableTypes, "/");
        glog.info(
            "Checking {} dialect for type of {} {}",
            new Object[]{this, tableTypeDisplay, tableId});
        try (ResultSet rs =
            metadata.getTables(
                tableId.catalogName(),
                tableId.schemaName(),
                tableId.tableName(),
                tableTypes)) {
            if (rs.next()) {
                String type = rs.getString(4);
                try {
                    return TableType.get(type);
                } catch (IllegalArgumentException e) {
                    glog.warn("Unknown table type {} for {}, using TABLE", type, tableId, e);
                    return TableType.TABLE;
                }
            }
        }
        glog.warn(
            "{} dialect did not find type for {} {}, using TABLE",
            this,
            tableTypeDisplay,
            tableId);
        return TableType.TABLE;
    }

    protected ColumnDefinition columnDefinition(
        ResultSet resultSet,
        ColumnId id,
        int jdbcType,
        String typeName,
        String classNameForType,
        ColumnDefinition.Nullability nullability,
        ColumnDefinition.Mutability mutability,
        int precision,
        int scale,
        Boolean signedNumbers,
        Integer displaySize,
        Boolean autoIncremented,
        Boolean caseSensitive,
        Boolean searchable,
        Boolean currency,
        Boolean isPrimaryKey) {
        return new ColumnDefinition(
            id,
            jdbcType,
            typeName,
            classNameForType,
            nullability,
            mutability,
            precision,
            scale,
            signedNumbers != null ? signedNumbers : false,
            displaySize != null ? displaySize : 0,
            autoIncremented != null ? autoIncremented : false,
            caseSensitive != null ? caseSensitive : false,
            searchable != null ? searchable : false,
            currency != null ? currency : false,
            isPrimaryKey != null ? isPrimaryKey : false);
    }

    @Override
    public TimestampIncrementingCriteria criteriaFor(
        ColumnId incrementingColumn, List<ColumnId> timestampColumns) {
        return new TimestampIncrementingCriteria(
            incrementingColumn,
            timestampColumns,
            this.zoneId,
            ((JdbcSourceConnectorConfig) this.config).getDateCalendarSystem());
    }

    protected String fieldNameFor(ColumnDefinition columnDefinition) {
        return columnDefinition.id().aliasOrName();
    }

    @Override
    public String addFieldToSchema(ColumnDefinition columnDefn, SchemaBuilder builder) {
        return this.addFieldToSchema(
            columnDefn,
            builder,
            this.fieldNameFor(columnDefn),
            columnDefn.type(),
            columnDefn.isOptional());
    }

    protected String addFieldToSchema(
        ColumnDefinition columnDefn,
        SchemaBuilder builder,
        String fieldName,
        int sqlType,
        boolean optional) {
        int precision = columnDefn.precision();
        int scale = columnDefn.scale();
        switch (sqlType) {
            case -16:
            case -15:
            case -9:
            case -1:
            case 1:
            case 12:
            case 70:
            case 2005:
            case 2009:
            case 2011:
                builder.field(
                    fieldName, optional ? Schema.OPTIONAL_STRING_SCHEMA : Schema.STRING_SCHEMA);
                break;
            case -8:
            case 1111:
            case 2000:
            case 2001:
            case 2002:
            case 2003:
            case 2006:
            default:
                glog.warn(
                    "JDBC type {} ({}) not currently supported",
                    sqlType,
                    columnDefn.typeName());
                return null;
            case -7:
                builder.field(
                    fieldName, optional ? Schema.OPTIONAL_INT8_SCHEMA : Schema.INT8_SCHEMA);
                break;
            case -6:
                if (columnDefn.isSignedNumber()) {
                    builder.field(
                        fieldName, optional ? Schema.OPTIONAL_INT8_SCHEMA : Schema.INT8_SCHEMA);
                } else {
                    builder.field(
                        fieldName,
                        optional ? Schema.OPTIONAL_INT16_SCHEMA : Schema.INT16_SCHEMA);
                }
                break;
            case -5:
                builder.field(
                    fieldName, optional ? Schema.OPTIONAL_INT64_SCHEMA : Schema.INT64_SCHEMA);
                break;
            case -4:
            case -3:
            case -2:
            case 2004:
                builder.field(
                    fieldName, optional ? Schema.OPTIONAL_BYTES_SCHEMA : Schema.BYTES_SCHEMA);
                break;
            case 0:
                glog.debug("JDBC type 'NULL' not currently supported for column '{}'", fieldName);
                return null;
            case 2:
                if (this.mapNumerics == JdbcSourceConnectorConfig.NumericMapping.PRECISION_ONLY) {
                    glog.debug("NUMERIC with precision: '{}' and scale: '{}'", precision, scale);
                    if (scale == 0 && precision <= 18) {
                        builder.field(fieldName, this.integerSchema(optional, precision));
                        break;
                    }
                } else if (this.mapNumerics == JdbcSourceConnectorConfig.NumericMapping.BEST_FIT) {
                    glog.debug("NUMERIC with precision: '{}' and scale: '{}'", precision, scale);
                    if (precision <= 18) {
                        if (scale < 1 && scale >= -84) {
                            builder.field(fieldName, this.integerSchema(optional, precision));
                            break;
                        } else if (scale > 0) {
                            Schema schema =
                                optional
                                    ? Schema.OPTIONAL_FLOAT64_SCHEMA
                                    : Schema.FLOAT64_SCHEMA;
                            builder.field(fieldName, schema);
                            break;
                        }
                    }
                } else if (this.mapNumerics
                    == JdbcSourceConnectorConfig.NumericMapping.BEST_FIT_EAGER_DOUBLE) {
                    glog.debug("NUMERIC with precision: '{}' and scale: '{}'", precision, scale);
                    if (scale < 1 && scale >= -84) {
                        if (precision <= 18) {
                            builder.field(fieldName, this.integerSchema(optional, precision));
                            break;
                        }
                    } else if (scale > 0) {
                        Schema schema =
                            optional ? Schema.OPTIONAL_FLOAT64_SCHEMA : Schema.FLOAT64_SCHEMA;
                        builder.field(fieldName, schema);
                        break;
                    }
                }
                // NUMERIC without an exact primitive mapping uses the DECIMAL schema.
                // fall through
            case 3:
                glog.debug("DECIMAL with precision: '{}' and scale: '{}'", precision, scale);
                scale = this.decimalScale(columnDefn);
                SchemaBuilder fieldBuilder = Decimal.builder(scale);
                fieldBuilder.parameter("connect.decimal.precision", Integer.toString(precision));
                if (optional) {
                    fieldBuilder.optional();
                }

                builder.field(fieldName, fieldBuilder.build());
                break;
            case 4:
                if (columnDefn.isSignedNumber()) {
                    builder.field(
                        fieldName,
                        optional ? Schema.OPTIONAL_INT32_SCHEMA : Schema.INT32_SCHEMA);
                } else {
                    builder.field(
                        fieldName,
                        optional ? Schema.OPTIONAL_INT64_SCHEMA : Schema.INT64_SCHEMA);
                }
                break;
            case 5:
                if (columnDefn.isSignedNumber()) {
                    builder.field(
                        fieldName,
                        optional ? Schema.OPTIONAL_INT16_SCHEMA : Schema.INT16_SCHEMA);
                } else {
                    builder.field(
                        fieldName,
                        optional ? Schema.OPTIONAL_INT32_SCHEMA : Schema.INT32_SCHEMA);
                }
                break;
            case 6:
            case 8:
                builder.field(
                    fieldName,
                    optional ? Schema.OPTIONAL_FLOAT64_SCHEMA : Schema.FLOAT64_SCHEMA);
                break;
            case 7:
                builder.field(
                    fieldName,
                    optional ? Schema.OPTIONAL_FLOAT32_SCHEMA : Schema.FLOAT32_SCHEMA);
                break;
            case 16:
                builder.field(
                    fieldName,
                    optional ? Schema.OPTIONAL_BOOLEAN_SCHEMA : Schema.BOOLEAN_SCHEMA);
                break;
            case 91:
                SchemaBuilder dateSchemaBuilder = Date.builder();
                if (optional) {
                    dateSchemaBuilder.optional();
                }

                builder.field(fieldName, dateSchemaBuilder.build());
                break;
            case 92:
                SchemaBuilder timeSchemaBuilder = Time.builder();
                if (optional) {
                    timeSchemaBuilder.optional();
                }

                builder.field(fieldName, timeSchemaBuilder.build());
                break;
            case 93:
                builder.field(fieldName, this.tsGranularity.schemaFunction.apply(optional));
        }

        return fieldName;
    }

    private Schema integerSchema(boolean optional, int precision) {
        Schema schema;
        if (precision > 9) {
            schema = optional ? Schema.OPTIONAL_INT64_SCHEMA : Schema.INT64_SCHEMA;
        } else if (precision > 4) {
            schema = optional ? Schema.OPTIONAL_INT32_SCHEMA : Schema.INT32_SCHEMA;
        } else if (precision > 2) {
            schema = optional ? Schema.OPTIONAL_INT16_SCHEMA : Schema.INT16_SCHEMA;
        } else {
            schema = optional ? Schema.OPTIONAL_INT8_SCHEMA : Schema.INT8_SCHEMA;
        }

        return schema;
    }

    @Override
    public void applyDdlStatements(Connection connection, List<String> statements)
        throws SQLException {
        try (Statement statement = connection.createStatement()) {
            for (String ddlStatement : statements) {
                statement.executeUpdate(ddlStatement);
            }
        }

        try {
            connection.commit();
        } catch (SQLException | RuntimeException failure) {
            try {
                connection.rollback();
            } catch (SQLException rollbackFailure) {
                failure.addSuppressed(rollbackFailure);
            }
            throw failure;
        }
    }

    @Override
    public DatabaseDialect.ColumnConverter createColumnConverter(ColumnMapping mapping) {
        return this.columnConverterFor(
            mapping,
            mapping.columnDefn(),
            mapping.columnNumber(),
            this.jdbcDriverInfo().jdbcVersionAtLeast(4, 0));
    }

    protected DatabaseDialect.ColumnConverter columnConverterFor(
        ColumnMapping mapping, ColumnDefinition defn, int col, boolean isJdbc4) {
        switch (mapping.columnDefn().type()) {
            case -16:
            case -15:
            case -9:
                return rs -> rs.getNString(col);
            case -8:
            case 0:
            case 1111:
            case 2000:
            case 2001:
            case 2002:
            case 2003:
            case 2006:
            default:
                return null;
            case -7:
                return rs -> rs.getByte(col);
            case -6:
                if (defn.isSignedNumber()) {
                    return rs -> rs.getByte(col);
                }

                return rs -> rs.getShort(col);
            case -5:
                return rs -> rs.getLong(col);
            case -4:
            case -3:
            case -2:
                return rs -> rs.getBytes(col);
            case -1:
            case 1:
            case 12:
                return rs -> rs.getString(col);
            case 2:
                if (this.mapNumerics == JdbcSourceConnectorConfig.NumericMapping.PRECISION_ONLY) {
                    int precisionx = defn.precision();
                    int scalex = defn.scale();
                    glog.trace("NUMERIC with precision: '{}' and scale: '{}'", precisionx, scalex);
                    if (scalex == 0 && precisionx <= 18) {
                        if (precisionx > 9) {
                            return rs -> rs.getLong(col);
                        } else if (precisionx > 4) {
                            return rs -> rs.getInt(col);
                        } else {
                            if (precisionx > 2) {
                                return rs -> rs.getShort(col);
                            }

                            return rs -> rs.getByte(col);
                        }
                    }
                } else if (this.mapNumerics == JdbcSourceConnectorConfig.NumericMapping.BEST_FIT) {
                    int precisionx = defn.precision();
                    int scalex = defn.scale();
                    glog.trace("NUMERIC with precision: '{}' and scale: '{}'", precisionx, scalex);
                    if (precisionx <= 18) {
                        if (scalex < 1 && scalex >= -84) {
                            if (precisionx > 9) {
                                return rs -> rs.getLong(col);
                            } else if (precisionx > 4) {
                                return rs -> rs.getInt(col);
                            } else {
                                if (precisionx > 2) {
                                    return rs -> rs.getShort(col);
                                }

                                return rs -> rs.getByte(col);
                            }
                        } else if (scalex > 0) {
                            return rs -> rs.getDouble(col);
                        }
                    }
                } else if (this.mapNumerics
                    == JdbcSourceConnectorConfig.NumericMapping.BEST_FIT_EAGER_DOUBLE) {
                    int precisionx = defn.precision();
                    int scalex = defn.scale();
                    glog.trace("NUMERIC with precision: '{}' and scale: '{}'", precisionx, scalex);
                    if (scalex < 1 && scalex >= -84) {
                        if (precisionx <= 18) {
                            if (precisionx > 9) {
                                return rs -> rs.getLong(col);
                            } else if (precisionx > 4) {
                                return rs -> rs.getInt(col);
                            } else {
                                if (precisionx > 2) {
                                    return rs -> rs.getShort(col);
                                }

                                return rs -> rs.getByte(col);
                            }
                        }
                    } else if (scalex > 0) {
                        return rs -> rs.getDouble(col);
                    }
                }
                // Keep the BigDecimal converter aligned with the DECIMAL schema fallback.
                // fall through
            case 3:
                int precision = defn.precision();
                glog.debug("DECIMAL with precision: '{}' and scale: '{}'", precision, defn.scale());
                int scale = this.decimalScale(defn);
                return rs -> rs.getBigDecimal(col, scale);
            case 4:
                if (defn.isSignedNumber()) {
                    return rs -> rs.getInt(col);
                }

                return rs -> rs.getLong(col);
            case 5:
                if (defn.isSignedNumber()) {
                    return rs -> rs.getShort(col);
                }

                return rs -> rs.getInt(col);
            case 6:
            case 8:
                return rs -> rs.getDouble(col);
            case 7:
                return rs -> rs.getFloat(col);
            case 16:
                return rs -> rs.getBoolean(col);
            case 70:
                return rs -> {
                    URL url = rs.getURL(col);
                    return url != null ? url.toString() : null;
                };
            case 91:
                return rs -> {
                    java.sql.Date sqlDate =
                        rs.getDate(col, DateTimeUtils.getZoneIdCalendar(this.dateTimeZoneId));
                    return this.dateCalendarSystem.isModern()
                        ? DateTimeUtils.convertToModernDate(sqlDate, this.dateTimeZoneId)
                        : sqlDate;
                };
            case 92:
                return rs -> rs.getTime(col, DateTimeUtils.getZoneIdCalendar(this.zoneId));
            case 93:
                return rs -> {
                    Timestamp timestamp =
                        rs.getTimestamp(col, DateTimeUtils.getZoneIdCalendar(this.zoneId));
                    if (this.dateCalendarSystem.isModern()) {
                        timestamp = DateTimeUtils.convertToModernTimestamp(timestamp, this.zoneId);
                    }

                    return this.tsGranularity.fromTimestamp.apply(timestamp, this.zoneId);
                };
            case 2004:
                return rs -> {
                    Blob blob = rs.getBlob(col);
                    if (blob == null) {
                        return null;
                    } else {
                        try {
                            if (blob.length() > 2147483647L) {
                                throw new IOException("Can't process BLOBs longer than 2147483647");
                            }

                            return blob.getBytes(1L, (int) blob.length());
                        } finally {
                            if (isJdbc4) {
                                this.free(blob);
                            }
                        }
                    }
                };
            case 2005:
                return rs -> {
                    Clob clob = rs.getClob(col);
                    if (clob == null) {
                        return null;
                    } else {
                        try {
                            if (clob.length() > 2147483647L) {
                                throw new IOException("Can't process CLOBs longer than 2147483647");
                            }

                            return clob.getSubString(1L, (int) clob.length());
                        } finally {
                            if (isJdbc4) {
                                this.free(clob);
                            }
                        }
                    }
                };
            case 2009:
                return rs -> {
                    SQLXML xml = rs.getSQLXML(col);
                    return xml != null ? xml.getString() : null;
                };
            case 2011:
                return rs -> {
                    Clob clob = rs.getNClob(col);
                    if (clob == null) {
                        return null;
                    } else {
                        try {
                            if (clob.length() > 2147483647L) {
                                throw new IOException(
                                    "Can't process NCLOBs longer than 2147483647");
                            }

                            return clob.getSubString(1L, (int) clob.length());
                        } finally {
                            if (isJdbc4) {
                                this.free(clob);
                            }
                        }
                    }
                };
        }
    }

    protected int decimalScale(ColumnDefinition defn) {
        return defn.scale() == -127 ? 127 : defn.scale();
    }

    protected void free(Blob blob) throws SQLException {
        blob.free();
    }

    protected void free(Clob clob) throws SQLException {
        clob.free();
    }

    @Override
    public String buildInsertStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("INSERT INTO ");
        builder.append(table);
        builder.append("(");
        builder.appendList()
            .delimitedBy(",")
            .transformedBy(ExpressionBuilder.columnNames())
            .of(keyColumns, nonKeyColumns);
        builder.append(") VALUES(");
        builder.appendMultiple(",", "?", keyColumns.size() + nonKeyColumns.size());
        builder.append(")");
        return builder.toString();
    }

    @Override
    public String buildUpdateStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("UPDATE ");
        builder.append(table);
        builder.append(" SET ");
        builder.appendList()
            .delimitedBy(", ")
            .transformedBy(ExpressionBuilder.columnNamesWith(" = ?"))
            .of(nonKeyColumns);
        if (!keyColumns.isEmpty()) {
            builder.append(" WHERE ");
            builder.appendList()
                .delimitedBy(" AND ")
                .transformedBy(ExpressionBuilder.columnNamesWith(" = ?"))
                .of(keyColumns);
        }

        return builder.toString();
    }

    @Override
    public String buildUpsertQueryStatement(
        TableId table, Collection<ColumnId> keyColumns, Collection<ColumnId> nonKeyColumns) {
        throw new UnsupportedOperationException();
    }

    @Override
    public final String buildDeleteStatement(TableId table, Collection<ColumnId> keyColumns) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("DELETE FROM ");
        builder.append(table);
        if (!keyColumns.isEmpty()) {
            builder.append(" WHERE ");
            builder.appendList()
                .delimitedBy(" AND ")
                .transformedBy(ExpressionBuilder.columnNamesWith(" = ?"))
                .of(keyColumns);
        }

        return builder.toString();
    }

    @Override
    public DatabaseDialect.StatementBinder statementBinder(
        PreparedStatement statement,
        JdbcSinkConfig.PrimaryKeyMode pkMode,
        SchemaPair schemaPair,
        FieldsMetadata fieldsMetadata,
        JdbcSinkConfig.InsertMode insertMode,
        boolean replaceNullWithDefault) {
        return new PreparedStatementBinder(
            this,
            statement,
            pkMode,
            schemaPair,
            fieldsMetadata,
            insertMode,
            replaceNullWithDefault);
    }

    @Override
    public void bindField(PreparedStatement statement, int index, Schema schema, Object value)
        throws SQLException {
        this.bindFieldInternal(statement, index, schema, value, null, null);
    }

    @Override
    public void bindField(
        PreparedStatement statement,
        int index,
        Schema schema,
        Object value,
        ColumnDefinition colDef,
        String fieldName)
        throws SQLException {
        this.bindFieldInternal(statement, index, schema, value, colDef, fieldName);
    }

    private void bindFieldInternal(
        PreparedStatement statement,
        int index,
        Schema schema,
        Object value,
        ColumnDefinition colDef,
        String fieldName)
        throws SQLException {
        if (value == null) {
            Integer type = this.getSqlTypeForSchema(schema);
            if (type != null) {
                statement.setNull(index, type);
            } else {
                statement.setObject(index, null);
            }
        } else {
            boolean bound = this.maybeBindLogical(statement, index, schema, value);
            if (!bound) {
                bound = this.maybeBindPrimitive(statement, index, schema, value, fieldName);
            }

            if (!bound) {
                throw new ConnectException("Unsupported source data type: " + schema.type());
            }
        }
    }

    protected Integer getSqlTypeForSchema(Schema schema) {
        return null;
    }

    protected boolean maybeBindPrimitive(
        PreparedStatement statement, int index, Schema schema, Object value, String fieldName)
        throws SQLException {
        switch (schema.type()) {
            case INT8:
                statement.setByte(index, (Byte) value);
                break;
            case INT16:
                statement.setShort(index, (Short) value);
                break;
            case INT32:
                statement.setInt(index, (Integer) value);
                break;
            case INT64:
                if (this.config instanceof JdbcSinkConfig
                    && this.timestampFieldsList.contains(fieldName)) {
                    Timestamp ts;
                    switch (this.timestampPrecisionMode) {
                        case MICROSECONDS:
                        ts = DateTimeUtils.formatSinkMicrosTimestamp((Long) value);
                        break;
                        case NANOSECONDS:
                        ts = DateTimeUtils.formatSinkNanosTimestamp((Long) value);
                        break;
                        default:
                        throw new IllegalStateException(
                            "Unexpected precision: " + this.timestampPrecisionMode);
                    }

                    if (this.dateCalendarSystem.isModern()) {
                        ts = DateTimeUtils.convertToLegacyTimestamp(ts, this.zoneId);
                    }

                    statement.setTimestamp(index, ts, DateTimeUtils.getZoneIdCalendar(this.zoneId));
                } else {
                    statement.setLong(index, (Long) value);
                }
                break;
            case FLOAT32:
                statement.setFloat(index, (Float) value);
                break;
            case FLOAT64:
                statement.setDouble(index, (Double) value);
                break;
            case BOOLEAN:
                statement.setBoolean(index, (Boolean) value);
                break;
            case STRING:
                if (!(this.config instanceof JdbcSinkConfig)
                    || !this.timestampFieldsList.contains(fieldName)) {
                    statement.setString(index, (String) value);
                } else if (this.timestampPrecisionMode.equals(
                    JdbcSinkConfig.TimestampPrecisionMode.MICROSECONDS)) {
                    Timestamp ts = DateTimeUtils.formatSinkMicrosTimestamp((String) value);
                    statement.setTimestamp(index, ts, DateTimeUtils.getZoneIdCalendar(this.zoneId));
                } else if (this.timestampPrecisionMode.equals(
                    JdbcSinkConfig.TimestampPrecisionMode.NANOSECONDS)) {
                    Timestamp ts = DateTimeUtils.formatSinkNanosTimestamp((String) value);
                    statement.setTimestamp(index, ts, DateTimeUtils.getZoneIdCalendar(this.zoneId));
                }
                break;
            case BYTES:
                byte[] bytes;
                if (value instanceof ByteBuffer) {
                    ByteBuffer buffer = ((ByteBuffer) value).slice();
                    bytes = new byte[buffer.remaining()];
                    buffer.get(bytes);
                } else {
                    bytes = (byte[]) value;
                }

                statement.setBytes(index, bytes);
                break;
            default:
                return false;
        }

        return true;
    }

    protected boolean maybeBindLogical(
        PreparedStatement statement, int index, Schema schema, Object value)
        throws SQLException {
        if (schema.name() != null) {
            switch (schema.name()) {
                case "org.apache.kafka.connect.data.Date":
                    java.sql.Date sqlDate = new java.sql.Date(((java.util.Date) value).getTime());
                    if (this.dateCalendarSystem.isModern()) {
                        sqlDate =
                            DateTimeUtils.convertToLegacyDate(
                                (java.util.Date) value, this.dateTimeZoneId);
                    }

                    statement.setDate(
                        index, sqlDate, DateTimeUtils.getZoneIdCalendar(this.dateTimeZoneId));
                    return true;
                case "org.apache.kafka.connect.data.Decimal":
                    statement.setBigDecimal(index, (BigDecimal) value);
                    return true;
                case "org.apache.kafka.connect.data.Time":
                    statement.setTime(
                        index,
                        new java.sql.Time(((java.util.Date) value).getTime()),
                        DateTimeUtils.getZoneIdCalendar(this.zoneId));
                    return true;
                case "org.apache.kafka.connect.data.Timestamp":
                    Timestamp sqlTimestamp = new Timestamp(((java.util.Date) value).getTime());
                    if (this.dateCalendarSystem.isModern()) {
                        sqlTimestamp =
                            DateTimeUtils.convertToLegacyTimestamp(
                                (java.util.Date) value, this.zoneId);
                    }

                    statement.setTimestamp(
                        index, sqlTimestamp, DateTimeUtils.getZoneIdCalendar(this.zoneId));
                    return true;
                default:
                    return false;
            }
        } else {
            return false;
        }
    }

    @Override
    public String buildCreateTableStatement(TableId table, Collection<SinkRecordField> fields) {
        ExpressionBuilder builder = this.expressionBuilder();
        List<String> pkFieldNames = this.extractPrimaryKeyFieldNames(fields);
        builder.append("CREATE TABLE ");
        builder.append(table);
        builder.append(" (");
        this.writeColumnsSpec(builder, fields);
        if (!pkFieldNames.isEmpty()) {
            builder.append(",");
            builder.append(System.lineSeparator());
            builder.append("PRIMARY KEY(");
            builder.appendList()
                .delimitedBy(",")
                .transformedBy(ExpressionBuilder.quote())
                .of(pkFieldNames);
            builder.append(")");
        }

        builder.append(")");
        return builder.toString();
    }

    @Override
    public String buildDropTableStatement(TableId table, DropOptions options) {
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("DROP TABLE ");
        builder.append(table);
        if (options.ifExists()) {
            builder.append(" IF EXISTS");
        }

        if (options.cascade()) {
            builder.append(" CASCADE");
        }

        return builder.toString();
    }

    @Override
    public List<String> buildAlterTable(TableId table, Collection<SinkRecordField> fields) {
        boolean newlines = fields.size() > 1;
        ExpressionBuilder.Transform<SinkRecordField> transform =
            (builderx, field) -> {
                if (newlines) {
                    builderx.appendNewLine();
                    }

                builderx.append("ADD ");
                this.writeColumnSpec(builderx, field);
                };
        ExpressionBuilder builder = this.expressionBuilder();
        builder.append("ALTER TABLE ");
        builder.append(table);
        builder.append(" ");
        builder.appendList().delimitedBy(",").transformedBy(transform).of(fields);
        return Collections.singletonList(builder.toString());
    }

    @Override
    public void validateSpecificColumnTypes(ResultSetMetaData rsMetadata, List<ColumnId> columns)
        throws ConnectException {
    }

    protected List<String> extractPrimaryKeyFieldNames(Collection<SinkRecordField> fields) {
        List<String> pks = new ArrayList<>();

        for (SinkRecordField f : fields) {
            if (f.isPrimaryKey()) {
                pks.add(f.name());
            }
        }

        return pks;
    }

    protected void writeColumnsSpec(ExpressionBuilder builder, Collection<SinkRecordField> fields) {
        ExpressionBuilder.Transform<SinkRecordField> transform =
            (b, field) -> {
                b.append(System.lineSeparator());
                this.writeColumnSpec(b, field);
                };
        builder.appendList().delimitedBy(",").transformedBy(transform).of(fields);
    }

    protected void writeColumnSpec(ExpressionBuilder builder, SinkRecordField f) {
        builder.appendColumnName(f.name());
        builder.append(" ");
        String sqlType = this.getSqlType(f);
        builder.append(sqlType);
        if (f.defaultValue() != null) {
            builder.append(" DEFAULT ");
            this.formatColumnValue(
                builder,
                f.schemaName(),
                f.schemaParameters(),
                f.schemaType(),
                f.defaultValue());
        } else if (this.isColumnOptional(f)) {
            builder.append(" NULL");
        } else {
            builder.append(" NOT NULL");
        }
    }

    protected boolean isColumnOptional(SinkRecordField field) {
        return field.isOptional();
    }

    protected void formatColumnValue(
        ExpressionBuilder builder,
        String schemaName,
        Map<String, String> schemaParameters,
        Type type,
        Object value) {
        if (schemaName != null) {
            switch (schemaName) {
                case "org.apache.kafka.connect.data.Decimal":
                    if (!(value instanceof BigDecimal)) {
                        throw new ConnectException(
                            "Unsupported value type for Decimal column value: "
                                + (value == null ? "null" : value.getClass().getName()));
                    }

                    builder.append(value);
                    return;
                case "org.apache.kafka.connect.data.Date":
                    builder.appendStringQuoted(
                        DateTimeUtils.formatDate((java.util.Date) value, this.dateTimeZoneId));
                    return;
                case "org.apache.kafka.connect.data.Time":
                    builder.appendStringQuoted(
                        DateTimeUtils.formatTime((java.util.Date) value, this.zoneId));
                    return;
                case "org.apache.kafka.connect.data.Timestamp":
                    builder.appendStringQuoted(
                        DateTimeUtils.formatTimestamp((java.util.Date) value, this.zoneId));
                    return;
            }
        }

        switch (type) {
            case INT8:
            case INT16:
            case INT32:
            case INT64:
            case FLOAT32:
            case FLOAT64:
                builder.append(value);
                break;
            case BOOLEAN:
                builder.append(Character.valueOf((char) ((Boolean) value ? '1' : '0')));
                break;
            case STRING:
                builder.appendStringQuoted(value);
                break;
            case BYTES:
                byte[] bytes;
                if (value instanceof ByteBuffer) {
                    ByteBuffer buffer = ((ByteBuffer) value).slice();
                    bytes = new byte[buffer.remaining()];
                    buffer.get(bytes);
                } else {
                    bytes = (byte[]) value;
                }

                builder.appendBinaryLiteral(bytes);
                break;
            default:
                throw new ConnectException("Unsupported type for column value: " + type);
        }
    }

    protected String getSqlType(SinkRecordField f) {
        throw new ConnectException(
            String.format(
                "%s (%s) type doesn't have a mapping to the SQL database column type",
                f.schemaName(), f.schemaType()));
    }

    protected static int decimalScaleOf(SinkRecordField field) {
        String scale =
            field.schemaParameters() == null ? null : field.schemaParameters().get("scale");

        try {
            return Integer.parseInt(scale);
        } catch (NumberFormatException failure) {
            throw new ConnectException(
                "Invalid Decimal scale parameter for field '"
                    + field.name()
                    + "'; expected an integer",
                failure);
        }
    }

    protected String sanitizedUrl(String url) {
        return url.replaceAll("(?i)([?&]([^=&]*)password([^=&]*)=)[^&]*", "$1****");
    }

    protected JdbcCredentialsProvider getJdbcCredentialsProvider(AbstractConfig config) {
        String username = config.getString("connection.user");
        Password dbPassword = config.getPassword("connection.password");

        try {
            JdbcCredentialsProvider provider =
                (JdbcCredentialsProvider)
                    config.getClass("jdbc.credentials.provider.class").newInstance();
            if (provider instanceof Configurable) {
                Map<String, Object> configs =
                    config.originalsWithPrefix("jdbc.credentials.provider.");
                configs.remove(
                    "jdbc.credentials.provider.class"
                        .substring("jdbc.credentials.provider.".length()));
                if (StringUtils.isNotBlank(username)) {
                    configs.put("connection.user", username);
                }

                if (dbPassword != null && StringUtils.isNotBlank(dbPassword.value())) {
                    configs.put("connection.password", dbPassword.value());
                }

                ((Configurable) provider).configure(configs);
            }

            return provider;
        } catch (IllegalAccessException | InstantiationException | ClassCastException failure) {
            throw new ConnectException(
                "Invalid class for: jdbc.credentials.provider.class", failure);
        }
    }

    @Override
    public String identifier() {
        return this.name() + " database " + this.sanitizedUrl(this.jdbcUrl);
    }

    @Override
    public String toString() {
        return this.name();
    }

    @Override
    public String resolveSynonym(Connection connection, String synonymName) throws SQLException {
        DatabaseMetaData metadata = connection.getMetaData();
        String tableName = this.parseTableIdentifier(synonymName).tableName();
        ResultSet tableRs = metadata.getTables(null, null, tableName, new String[]{"SYNONYM"});
        if (tableRs.next()) {
            ResultSet synonymRs = metadata.getColumns(null, null, tableName, null);
            if (synonymRs.next()) {
                return synonymRs.getString("TABLE_NAME");
            }
        }

        return null;
    }

    public static class Provider extends DatabaseDialectProvider.FixedScoreProvider {
        public Provider() {
            super(GenericDatabaseDialect.class.getSimpleName(), 10);
        }

        @Override
        public DatabaseDialect create(AbstractConfig config) {
            return new GenericDatabaseDialect(config);
        }
    }
}

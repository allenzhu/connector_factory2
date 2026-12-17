package io.automq.connect.aws.redshift.jdbc.source;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.util.ColumnDefinition;
import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.DateTimeUtils;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class TimestampIncrementingTableQuerier extends TableQuerier
    implements TimestampIncrementingCriteria.CriteriaValues {
    private static final Logger log =
        LoggerFactory.getLogger(TimestampIncrementingTableQuerier.class);
    protected final List<String> timestampColumnNames;
    protected TimestampIncrementingOffset committedOffset;
    protected TimestampIncrementingOffset offset;
    protected TimestampIncrementingCriteria criteria;
    protected final Map<String, String> partition;
    protected final String topic;
    protected final JdbcSourceConnectorConfig.TimestampGranularity timestampGranularity;
    private final List<ColumnId> timestampColumns;
    private String incrementingColumnName;
    private final long timestampDelay;
    private final ZoneId zoneId;
    private static String DATETIME = "datetime";

    public TimestampIncrementingTableQuerier(
        DatabaseDialect dialect,
        TableQuerier.QueryMode mode,
        String name,
        String topicPrefix,
        List<String> timestampColumnNames,
        String incrementingColumnName,
        Map<String, Object> offsetMap,
        Long timestampDelay,
        ZoneId zoneId,
        String suffix,
        JdbcSourceConnectorConfig.TimestampGranularity timestampGranularity) {
        super(dialect, mode, name, topicPrefix, suffix);
        this.incrementingColumnName = incrementingColumnName;
        this.timestampColumnNames =
            timestampColumnNames != null ? timestampColumnNames : Collections.emptyList();
        this.timestampDelay = timestampDelay;
        this.committedOffset = this.offset = TimestampIncrementingOffset.fromMap(offsetMap);
        this.timestampColumns = new ArrayList<>();

        for (String timestampColumn : this.timestampColumnNames) {
            if (timestampColumn != null && !timestampColumn.isEmpty()) {
                this.timestampColumns.add(new ColumnId(this.tableId, timestampColumn));
            }
        }

        switch (mode) {
            case TABLE:
                String tableName = this.tableId.tableName();
                this.topic = topicPrefix + tableName;
                this.partition = OffsetProtocols.sourcePartitionForProtocolV1(this.tableId);
                break;
            case QUERY:
                this.partition = Collections.singletonMap("query", "query");
                this.topic = topicPrefix;
                break;
            default:
                throw new ConnectException("Unexpected query mode: " + mode);
        }

        this.zoneId = zoneId;
        this.timestampGranularity = timestampGranularity;
        log.trace(
            "TimestampIncrementingTableQuerier initialized with zoneId: {},"
                + " timestampGranularity: {}",
            zoneId,
            timestampGranularity);
    }

    @Override
    protected void createPreparedStatement(Connection db) throws SQLException {
        log.debug("Creating PreparedStatement");
        this.findDefaultAutoIncrementingColumn(db);
        ColumnId incrementingColumn = null;
        if (this.incrementingColumnName != null && !this.incrementingColumnName.isEmpty()) {
            incrementingColumn = new ColumnId(this.tableId, this.incrementingColumnName);
        }

        ExpressionBuilder builder = this.dialect.expressionBuilder();
        switch (this.mode) {
            case TABLE:
                builder.append("SELECT * FROM ");
                builder.append(this.tableId);
                break;
            case QUERY:
                builder.append(this.query);
                break;
            default:
                throw new ConnectException(
                    "Unknown mode encountered when preparing query: " + this.mode);
        }

        this.criteria = this.dialect.criteriaFor(incrementingColumn, this.timestampColumns);
        this.criteria.whereClause(builder);
        this.addSuffixIfPresent(builder);
        String queryString = builder.toString();
        this.recordQuery(queryString);
        log.trace("{} prepared SQL query: {}", this, queryString);
        this.stmt = this.dialect.createPreparedStatement(db, queryString);
    }

    @Override
    public void maybeStartQuery(Connection db) throws SQLException, ConnectException {
        if (this.resultSet == null) {
            this.db = db;
            this.stmt = this.getOrCreatePreparedStatement(db);
            this.resultSet = this.executeQuery();
            String schemaName = this.tableId != null ? this.tableId.tableName() : null;
            ResultSetMetaData metadata = this.resultSet.getMetaData();
            this.dialect.validateSpecificColumnTypes(metadata, this.timestampColumns);
            this.schemaMapping = SchemaMapping.create(schemaName, metadata, this.dialect);
            log.debug("Current Result is null. Executing query.");
        } else {
            log.trace(
                "Current ResultSet {} isn't null. Continuing to seek.",
                this.resultSet.hashCode());
        }

        this.committedOffset = this.offset;
        log.trace("Set the committed offset: {}", this.committedOffset.getTimestampOffset());
    }

    private void findDefaultAutoIncrementingColumn(Connection db) throws SQLException {
        if (this.incrementingColumnName != null && this.incrementingColumnName.isEmpty()) {
            for (ColumnDefinition defn :
                this.dialect
                    .describeColumns(
                        db,
                        this.tableId.catalogName(),
                        this.tableId.schemaName(),
                        this.tableId.tableName(),
                        null)
                    .values()) {
                if (defn.isAutoIncrement()) {
                    this.incrementingColumnName = defn.id().name();
                    break;
                }
            }
        }

        if (this.incrementingColumnName != null && this.incrementingColumnName.isEmpty()) {
            log.debug("Falling back to describe '{}' table by querying {}", this.tableId, db);

            for (ColumnDefinition defnx :
                this.dialect.describeColumnsByQuerying(db, this.tableId).values()) {
                if (defnx.isAutoIncrement()) {
                    this.incrementingColumnName = defnx.id().name();
                    log.info(
                        "Found auto incrementing column after fallback: {}",
                        this.incrementingColumnName);
                    break;
                }
            }
        }
    }

    @Override
    protected ResultSet executeQuery() throws SQLException {
        this.criteria.setQueryParameters(this.stmt, this);
        log.trace("Statement to execute: {}", this.stmt.toString());
        return this.stmt.executeQuery();
    }

    @Override
    public SourceRecord extractRecord() throws SQLException {
        Struct record = new Struct(this.schemaMapping.schema());

        for (SchemaMapping.FieldSetter setter : this.schemaMapping.fieldSetters()) {
            try {
                setter.setField(record, this.resultSet);
            } catch (IOException failure) {
                log.warn("Error mapping fields into Connect record", failure);
                throw new ConnectException(failure);
            } catch (SQLException failure) {
                SQLException redacted = LogUtil.redactSensitiveData(failure);
                log.warn("SQL error mapping fields into Connect record", redacted);
                throw new DataException(redacted);
            }
        }

        this.offset =
            this.criteria.extractValues(
                this.schemaMapping.schema(),
                record,
                this.offset,
                this.timestampGranularity);
        return new SourceRecord(
            this.partition, this.offset.toMap(), this.topic, record.schema(), record);
    }

    @Override
    public void reset(long now, boolean resetOffset) {
        if (resetOffset) {
            this.offset = this.committedOffset;
        }

        super.reset(now, resetOffset);
    }

    @Override
    public Timestamp beginTimestampValue() {
        return this.offset.getTimestampOffset();
    }

    @Override
    public Timestamp endTimestampValue() throws SQLException {
        long currentDbTime =
            this.dialect
                .currentTimeOnDB(
                    this.stmt.getConnection(),
                    DateTimeUtils.getZoneIdCalendar(this.zoneId))
                .getTime();
        return new Timestamp(currentDbTime - this.timestampDelay);
    }

    @Override
    public Long lastIncrementedValue() {
        return this.offset.getIncrementingOffset();
    }

    @Override
    public String toString() {
        return "TimestampIncrementingTableQuerier{table="
            + this.tableId
            + ", query='"
            + this.query
            + '\''
            + ", topicPrefix='"
            + this.topicPrefix
            + '\''
            + ", incrementingColumn='"
            + (this.incrementingColumnName != null ? this.incrementingColumnName : "")
            + '\''
            + ", timestampColumns="
            + this.timestampColumnNames
            + '}';
    }
}

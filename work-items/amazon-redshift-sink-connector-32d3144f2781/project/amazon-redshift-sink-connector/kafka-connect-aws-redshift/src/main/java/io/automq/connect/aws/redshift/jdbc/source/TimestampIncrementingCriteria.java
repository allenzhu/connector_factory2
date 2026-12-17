package io.automq.connect.aws.redshift.jdbc.source;

import io.automq.connect.aws.redshift.jdbc.util.ColumnId;
import io.automq.connect.aws.redshift.jdbc.util.DateCalendarSystem;
import io.automq.connect.aws.redshift.jdbc.util.DateTimeUtils;
import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.LruCache;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class TimestampIncrementingCriteria {
    protected static final BigDecimal LONG_MAX_VALUE_AS_BIGDEC = new BigDecimal(Long.MAX_VALUE);
    protected final Logger log = LoggerFactory.getLogger(this.getClass());
    protected final List<ColumnId> timestampColumns;
    protected final ColumnId incrementingColumn;
    protected final ZoneId zoneId;
    protected final DateCalendarSystem dateCalendarSystem;
    private final LruCache<Schema, List<String>> caseAdjustedTimestampColumns;

    public TimestampIncrementingCriteria(
        ColumnId incrementingColumn, List<ColumnId> timestampColumns, ZoneId zoneId) {
        this.timestampColumns =
            timestampColumns != null ? timestampColumns : Collections.emptyList();
        this.incrementingColumn = incrementingColumn;
        this.zoneId = zoneId;
        this.caseAdjustedTimestampColumns = timestampColumns != null ? new LruCache<>(16) : null;
        this.dateCalendarSystem = DateCalendarSystem.LEGACY;
    }

    public TimestampIncrementingCriteria(
        ColumnId incrementingColumn,
        List<ColumnId> timestampColumns,
        ZoneId zoneId,
        DateCalendarSystem dateCalendarSystem) {
        this.timestampColumns =
            timestampColumns != null ? timestampColumns : Collections.emptyList();
        this.incrementingColumn = incrementingColumn;
        this.zoneId = zoneId;
        this.caseAdjustedTimestampColumns = timestampColumns != null ? new LruCache<>(16) : null;
        this.dateCalendarSystem = dateCalendarSystem;
    }

    protected boolean hasTimestampColumns() {
        return !this.timestampColumns.isEmpty();
    }

    protected boolean hasIncrementedColumn() {
        return this.incrementingColumn != null;
    }

    public void whereClause(ExpressionBuilder builder) {
        if (this.hasTimestampColumns() && this.hasIncrementedColumn()) {
            this.timestampIncrementingWhereClause(builder);
        } else if (this.hasTimestampColumns()) {
            this.timestampWhereClause(builder);
        } else if (this.hasIncrementedColumn()) {
            this.incrementingWhereClause(builder);
        }
    }

    public void setQueryParameters(
        PreparedStatement stmt, TimestampIncrementingCriteria.CriteriaValues values)
        throws SQLException {
        if (this.hasTimestampColumns() && this.hasIncrementedColumn()) {
            this.setQueryParametersTimestampIncrementing(stmt, values);
        } else if (this.hasTimestampColumns()) {
            this.setQueryParametersTimestamp(stmt, values);
        } else if (this.hasIncrementedColumn()) {
            this.setQueryParametersIncrementing(stmt, values);
        }
    }

    protected void setQueryParametersTimestampIncrementing(
        PreparedStatement stmt, TimestampIncrementingCriteria.CriteriaValues values)
        throws SQLException {
        Timestamp beginTime = values.beginTimestampValue();
        Timestamp endTime = values.endTimestampValue();
        Long incOffset = values.lastIncrementedValue();
        stmt.setTimestamp(1, endTime, DateTimeUtils.getZoneIdCalendar(this.zoneId));
        stmt.setTimestamp(2, beginTime, DateTimeUtils.getZoneIdCalendar(this.zoneId));
        stmt.setLong(3, incOffset);
        stmt.setTimestamp(4, beginTime, DateTimeUtils.getZoneIdCalendar(this.zoneId));
        this.log.debug(
            "Executing prepared statement with start time value = {} end time = {} and"
                + " incrementing value = {}",
            new Object[]{
                DateTimeUtils.formatTimestamp(beginTime, this.zoneId),
                DateTimeUtils.formatTimestamp(endTime, this.zoneId),
                incOffset
                });
    }

    protected void setQueryParametersIncrementing(
        PreparedStatement stmt, TimestampIncrementingCriteria.CriteriaValues values)
        throws SQLException {
        Long incOffset = values.lastIncrementedValue();
        stmt.setLong(1, incOffset);
        this.log.debug("Executing prepared statement with incrementing value = {}", incOffset);
    }

    protected void setQueryParametersTimestamp(
        PreparedStatement stmt, TimestampIncrementingCriteria.CriteriaValues values)
        throws SQLException {
        Timestamp beginTime = values.beginTimestampValue();
        Timestamp endTime = values.endTimestampValue();
        stmt.setTimestamp(1, beginTime, DateTimeUtils.getZoneIdCalendar(this.zoneId));
        stmt.setTimestamp(2, endTime, DateTimeUtils.getZoneIdCalendar(this.zoneId));
        this.log.debug(
            "Executing prepared statement with timestamp value = {} end time = {}",
            DateTimeUtils.formatTimestamp(beginTime, this.zoneId),
            DateTimeUtils.formatTimestamp(endTime, this.zoneId));
    }

    public TimestampIncrementingOffset extractValues(
        Schema schema,
        Struct record,
        TimestampIncrementingOffset previousOffset,
        JdbcSourceConnectorConfig.TimestampGranularity timestampGranularity) {
        Timestamp extractedTimestamp = null;
        if (this.hasTimestampColumns()) {
            extractedTimestamp = this.extractOffsetTimestamp(schema, record, timestampGranularity);

            assert previousOffset == null
                || previousOffset.getTimestampOffset() != null
                    && previousOffset.getTimestampOffset().compareTo(extractedTimestamp)
                        <= 0;
        }

        Long extractedId = null;
        if (this.hasIncrementedColumn()) {
            extractedId = this.extractOffsetIncrementedId(schema, record);

            assert previousOffset == null
                || previousOffset.getIncrementingOffset() == -1L
                || extractedId > previousOffset.getIncrementingOffset()
                || this.hasTimestampColumns();
        }

        return new TimestampIncrementingOffset(extractedTimestamp, extractedId);
    }

    protected Timestamp extractOffsetTimestamp(
        Schema schema,
        Struct record,
        JdbcSourceConnectorConfig.TimestampGranularity timestampGranularity) {
        this.caseAdjustedTimestampColumns.computeIfAbsent(
            schema, this::findCaseSensitiveTimestampColumns);

        for (String timestampColumn : this.caseAdjustedTimestampColumns.get(schema)) {
            Timestamp ts =
                timestampGranularity.toTimestamp.apply(
                    record.get(timestampColumn), this.zoneId);
            if (this.dateCalendarSystem.isModern()) {
                ts = DateTimeUtils.convertToLegacyTimestamp(ts, this.zoneId);
            }

            if (ts != null) {
                return ts;
            }
        }

        return null;
    }

    protected Long extractOffsetIncrementedId(Schema schema, Struct record) {
        Field field = schema.field(this.incrementingColumn.name());
        if (field == null) {
            throw new DataException(
                "Incrementing column "
                    + this.incrementingColumn.name()
                    + " not found in "
                    + schema.fields().stream()
                        .<CharSequence>map(Field::name)
                        .collect(Collectors.joining(",")));
        } else {
            Schema incrementingColumnSchema = field.schema();
            Object incrementingColumnValue = record.get(this.incrementingColumn.name());
            if (incrementingColumnValue == null) {
                throw new ConnectException(
                    "Null value for incrementing column of type: "
                        + incrementingColumnSchema.type());
            } else {
                Long extractedId;
                if (this.isIntegralPrimitiveType(incrementingColumnValue)) {
                    extractedId = ((Number) incrementingColumnValue).longValue();
                } else {
                    if (incrementingColumnSchema.name() == null
                        || !incrementingColumnSchema
                            .name()
                            .equals("org.apache.kafka.connect.data.Decimal")) {
                        throw new ConnectException(
                            "Invalid type for incrementing column: "
                                + incrementingColumnSchema.type());
                    }

                    extractedId = this.extractDecimalId(incrementingColumnValue);
                }

                this.log.trace("Extracted incrementing column value: {}", extractedId);
                return extractedId;
            }
        }
    }

    protected Long extractDecimalId(Object incrementingColumnValue) {
        BigDecimal decimal = (BigDecimal) incrementingColumnValue;
        if (decimal.compareTo(LONG_MAX_VALUE_AS_BIGDEC) > 0) {
            throw new ConnectException(
                "Decimal value for incrementing column exceeded Long.MAX_VALUE");
        } else if (decimal.scale() != 0) {
            throw new ConnectException("Scale of Decimal value for incrementing column must be 0");
        } else {
            return decimal.longValue();
        }
    }

    protected boolean isIntegralPrimitiveType(Object incrementingColumnValue) {
        return incrementingColumnValue instanceof Long
            || incrementingColumnValue instanceof Integer
            || incrementingColumnValue instanceof Short
            || incrementingColumnValue instanceof Byte;
    }

    protected String coalesceTimestampColumns(ExpressionBuilder builder) {
        if (this.timestampColumns.size() == 1) {
            builder.append(this.timestampColumns.get(0));
        } else {
            builder.append("COALESCE(");
            builder.appendList().delimitedBy(",").of(this.timestampColumns);
            builder.append(")");
        }

        return builder.toString();
    }

    protected void timestampIncrementingWhereClause(ExpressionBuilder builder) {
        builder.append(" WHERE ");
        this.coalesceTimestampColumns(builder);
        builder.append(" < ? AND ((");
        this.coalesceTimestampColumns(builder);
        builder.append(" = ? AND ");
        builder.append(this.incrementingColumn);
        builder.append(" > ?");
        builder.append(") OR ");
        this.coalesceTimestampColumns(builder);
        builder.append(" > ?)");
        builder.append(" ORDER BY ");
        this.coalesceTimestampColumns(builder);
        builder.append(",");
        builder.append(this.incrementingColumn);
        builder.append(" ASC");
    }

    protected void incrementingWhereClause(ExpressionBuilder builder) {
        builder.append(" WHERE ");
        builder.append(this.incrementingColumn);
        builder.append(" > ?");
        builder.append(" ORDER BY ");
        builder.append(this.incrementingColumn);
        builder.append(" ASC");
    }

    protected void timestampWhereClause(ExpressionBuilder builder) {
        builder.append(" WHERE ");
        this.coalesceTimestampColumns(builder);
        builder.append(" > ? AND ");
        this.coalesceTimestampColumns(builder);
        builder.append(" < ? ORDER BY ");
        this.coalesceTimestampColumns(builder);
        builder.append(" ASC");
    }

    private List<String> findCaseSensitiveTimestampColumns(Schema schema) {
        Map<String, List<String>> caseInsensitiveColumns =
            schema.fields().stream()
                .<String>map(Field::name)
                .collect(Collectors.groupingBy(String::toLowerCase));
        List<String> result = new ArrayList<>();

        for (ColumnId timestampColumn : this.timestampColumns) {
            String columnName = timestampColumn.name();
            if (schema.field(columnName) == null) {
                this.log.debug(
                    "Timestamp column name {} not found in columns read from database; falling"
                        + " back to a case-insensitive search",
                    columnName);
                List<String> caseInsensitiveMatches =
                    caseInsensitiveColumns.get(columnName.toLowerCase());
                if (caseInsensitiveMatches == null || caseInsensitiveMatches.isEmpty()) {
                    throw new DataException(
                        "Timestamp column "
                            + columnName
                            + " not found in "
                            + schema.fields().stream()
                                .<CharSequence>map(Field::name)
                                .collect(Collectors.joining(",")));
                }

                if (caseInsensitiveMatches.size() > 1) {
                    throw new DataException(
                        "Timestamp column "
                            + columnName
                            + " not found in columns read from database: "
                            + schema.fields().stream()
                                .<CharSequence>map(Field::name)
                                .collect(Collectors.joining(","))
                            + ". Could not fall back to case-insensitively selecting a"
                            + " column because there were multiple columns whose names"
                            + " case-insensitively matched the specified name: "
                            + String.join(",", caseInsensitiveMatches)
                            + ". To force the connector to choose between these columns,"
                            + " specify a value for the timestamp column configuration"
                            + " property that matches the desired column"
                            + " case-sensitively.");
                }

                String caseAdjustedColumnName = caseInsensitiveMatches.get(0);
                this.log.debug(
                    "Falling back on column {} for user-specified timestamp column {} (this is"
                        + " the only column that case-insensitively matches)",
                    caseAdjustedColumnName,
                    columnName);
                result.add(caseAdjustedColumnName);
            } else {
                this.log.trace(
                    "Timestamp column name {} case-sensitively matches column read from"
                        + " database",
                    columnName);
                result.add(columnName);
            }
        }

        return result;
    }

    public interface CriteriaValues {
        Timestamp beginTimestampValue() throws SQLException;

        Timestamp endTimestampValue() throws SQLException;

        Long lastIncrementedValue() throws SQLException;
    }
}

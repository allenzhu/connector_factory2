package io.automq.connect.aws.redshift.jdbc.util;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public class TableDefinition {
    private final TableId id;
    private final Map<String, ColumnDefinition> columnsByName = new LinkedHashMap<>();
    private final Map<String, String> pkColumnNames = new LinkedHashMap<>();
    private final TableType type;

    public TableDefinition(TableId id, Iterable<ColumnDefinition> columns) {
        this(id, columns, TableType.TABLE);
    }

    public TableDefinition(TableId id, Iterable<ColumnDefinition> columns, TableType type) {
        this.id = id;
        this.type = Objects.requireNonNull(type);

        for (ColumnDefinition defn : columns) {
            String columnName = defn.id().name();
            this.columnsByName.put(columnName, defn.forTable(this.id));
            if (defn.isPrimaryKey()) {
                this.pkColumnNames.put(columnName, columnName);
            }
        }
    }

    public TableId id() {
        return this.id;
    }

    public TableType type() {
        return this.type;
    }

    public int columnCount() {
        return this.columnsByName.size();
    }

    public ColumnDefinition definitionForColumn(String name) {
        return this.columnsByName.get(name);
    }

    public Collection<ColumnDefinition> definitionsForColumns() {
        return this.columnsByName.values();
    }

    public Collection<String> primaryKeyColumnNames() {
        return this.pkColumnNames.values();
    }

    public Set<String> columnNames() {
        return this.columnsByName.keySet();
    }

    @Override
    public int hashCode() {
        return this.id.hashCode();
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == null) {
            return true;
        } else if (!(obj instanceof TableDefinition)) {
            return false;
        } else {
            TableDefinition that = (TableDefinition) obj;
            return Objects.equals(this.id(), that.id())
                && Objects.equals(this.type(), that.type())
                && Objects.equals(this.definitionsForColumns(), that.definitionsForColumns());
        }
    }

    @Override
    public String toString() {
        return String.format(
            "Table{name='%s', type=%s columns=%s}",
            this.id, this.type, this.definitionsForColumns());
    }
}

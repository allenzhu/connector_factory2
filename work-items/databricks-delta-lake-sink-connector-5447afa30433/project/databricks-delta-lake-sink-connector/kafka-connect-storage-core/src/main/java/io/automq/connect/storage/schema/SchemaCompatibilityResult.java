package io.automq.connect.storage.schema;

public final class SchemaCompatibilityResult {
    private final boolean isInCompatible;
    private final SchemaIncompatibilityType schemaIncompatibilityType;

    public SchemaCompatibilityResult(
            boolean isInCompatible, SchemaIncompatibilityType schemaIncompatibilityType) {
        this.isInCompatible = isInCompatible;
        this.schemaIncompatibilityType = schemaIncompatibilityType;
    }

    public boolean isInCompatible() {
        return this.isInCompatible;
    }

    public SchemaIncompatibilityType getSchemaIncompatibilityType() {
        return this.schemaIncompatibilityType;
    }
}

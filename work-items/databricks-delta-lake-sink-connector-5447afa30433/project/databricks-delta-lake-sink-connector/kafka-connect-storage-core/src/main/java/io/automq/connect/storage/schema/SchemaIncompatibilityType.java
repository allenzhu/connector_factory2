package io.automq.connect.storage.schema;

public enum SchemaIncompatibilityType {
    DIFFERENT_SCHEMA,
    DIFFERENT_TYPE,
    DIFFERENT_NAME,
    DIFFERENT_PARAMS,
    DIFFERENT_VERSION,
    MISSING_REQUIRED_FIELD,
    INCOMPATIBLE_OPTIONALITY,
    NA;
}

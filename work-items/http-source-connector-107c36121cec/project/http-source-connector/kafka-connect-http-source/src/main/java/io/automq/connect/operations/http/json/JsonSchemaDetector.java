package io.automq.connect.operations.http.json;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.BinaryNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.automq.connect.utils.schema.PathMatcher;
import io.automq.connect.utils.schema.SchemaDetector;
import io.automq.connect.utils.schema.SchemaValidators;

import org.apache.kafka.connect.data.Schema;

import java.util.Map;

public class JsonSchemaDetector extends SchemaDetector {
    private PathMatcher optionalFields;

    public static Builder create() {
        return new Builder();
    }

    protected JsonSchemaDetector(Builder builder) {
        super((SchemaDetector.GenericBuilder) builder);
    }

    protected JsonSchemaDetector(JsonSchemaDetector original) {
        super((SchemaDetector) original);
    }

    protected JsonSchemaDetector nestedDetector(String fieldName) {
        Builder builder = JsonSchemaDetector.create();
        builder.withLogicalTypeMatcher(this.logicalTypeMatcher);
        builder.withName(this.name);
        builder.withOptionalFields(this.optionalFields());
        builder.withPath(this.path);
        builder.withChildPath(fieldName);
        builder.withEvolutionValidator(SchemaValidators.noValidation());
        builder.withCommonTypeValidator(this.commonTypeValidator);
        builder.withNameFormatter(this.nameFormatter);
        builder.withExamineNullFields(this.examineNullFields);
        return builder.build();
    }

    protected JsonSchemaDetector nestedDetector() {
        Builder builder = JsonSchemaDetector.create();
        builder.withLogicalTypeMatcher(this.logicalTypeMatcher);
        builder.withName(this.name);
        builder.withOptionalFields(this.optionalFields());
        builder.withPath(this.path);
        builder.withEvolutionValidator(SchemaValidators.noValidation());
        builder.withCommonTypeValidator(this.commonTypeValidator);
        builder.withNameFormatter(this.nameFormatter);
        builder.withExamineNullFields(this.examineNullFields);
        return builder.build();
    }

    protected PathMatcher optionalFields() {
        return this.optionalFields != null ? this.optionalFields : super.optionalFields();
    }

    private void setOptionalFields(PathMatcher optionalFields) {
        this.optionalFields = optionalFields;
    }

    protected JsonSchemaDetector clone() {
        return new JsonSchemaDetector(this);
    }

    public JsonSchemaDetector clear() {
        super.clear();
        return this;
    }

    public void examine(Object value) {
        if (value == null) {
            this.setOptional(true);
        } else if (value instanceof JsonNode) {
            this.examine((JsonNode) value);
        } else {
            super.examine(value);
        }
    }

    public void examine(JsonNode node) {
        if (node == null || node.isNull()) {
            this.setOptional(true);
        } else if (node.isTextual()) {
            this.examine(node.textValue());
        } else if (node.isBoolean()) {
            this.examine(node.booleanValue());
        } else if (node.isObject()) {
            this.examine((ObjectNode) node);
        } else if (node.isBinary()) {
            this.examine((BinaryNode) node);
        } else if (node.isNumber()) {
            this.examine(node.numberValue());
        } else if (node.isArray()) {
            this.examine((ArrayNode) node);
        }
    }

    public void examine(BinaryNode object) {
        if (object == null) {
            this.setOptional(true);
        } else {
            this.setType(Schema.Type.BYTES);
        }
    }

    public void examine(ObjectNode object) {
        if (object == null) {
            this.setOptional(true);
        } else if (this.setType(Schema.Type.STRUCT)) {
            if (object.isEmpty()) {
                this.setOptionalFields(PathMatcher.matchAll());
            }
            try {
                this.examineFields(object.fields(), Map.Entry::getKey, Map.Entry::getValue);
            } catch (IllegalArgumentException e) {
                this.setAsMap(Schema.STRING_SCHEMA, Schema.STRING_SCHEMA);
            }
        }
    }

    public void examine(ArrayNode array) {
        if (array == null) {
            this.setOptional(true);
        } else if (this.setType(Schema.Type.ARRAY)) {
            try {
                this.examineArrayElements((Iterable) array);
            } catch (IllegalArgumentException e) {
                this.setAsArray(Schema.STRING_SCHEMA);
            }
        }
    }

    public static class Builder extends SchemaDetector.GenericBuilder<Builder, JsonSchemaDetector> {
        public JsonSchemaDetector build() {
            return new JsonSchemaDetector(this);
        }

        protected Builder self() {
            return this;
        }
    }
}

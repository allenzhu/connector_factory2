package io.automq.connect.aws.redshift.jdbc.sink;

import io.automq.connect.aws.redshift.jdbc.util.StringUtils;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Schema.Type;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;

@FunctionalInterface
public interface RecordValidator {
    RecordValidator NO_OP = record -> {
    };

    void validate(SinkRecord record);

    default RecordValidator and(RecordValidator other) {
        if (other == null || other == NO_OP || other == this) {
            return this;
        } else {
            return this == NO_OP
                ? other
                : record -> {
                    this.validate(record);
                    other.validate(record);
                };
        }
    }

    static RecordValidator create(JdbcSinkConfig config) {
        RecordValidator requiresKey = requiresKey(config);
        RecordValidator requiresValue = requiresValue(config);
        RecordValidator keyValidator = NO_OP;
        RecordValidator valueValidator = NO_OP;
        switch (config.pkMode) {
            case RECORD_KEY:
                keyValidator = keyValidator.and(requiresKey);
                break;
            case RECORD_VALUE:
            case NONE:
                valueValidator = valueValidator.and(requiresValue);
                break;
            case KAFKA:
                break;
        }

        if (config.deleteEnabled) {
            keyValidator = keyValidator.and(requiresKey);
        } else {
            valueValidator = valueValidator.and(requiresValue);
        }

        return keyValidator.and(valueValidator);
    }

    static RecordValidator requiresValue(JdbcSinkConfig config) {
        return record -> {
            Schema valueSchema = record.valueSchema();
            if (record.value() == null
                || valueSchema == null
                || valueSchema.type() != Type.STRUCT) {
                throw new ConnectException(
                    String.format(
                        "Sink connector '%s' is configured with '%s=%s' and '%s=%s' and"
                            + " therefore requires records with a non-null Struct value and"
                            + " non-null Struct schema, but found record at"
                            + " (topic='%s',partition=%d,offset=%d,timestamp=%d) with a %s"
                            + " value and %s value schema.",
                        config.connectorName(),
                        "delete.enabled",
                        config.deleteEnabled,
                        "pk.mode",
                        config.pkMode.toString().toLowerCase(),
                        record.topic(),
                        record.kafkaPartition(),
                        record.kafkaOffset(),
                        record.timestamp(),
                        StringUtils.valueTypeOrNull(record.value()),
                        StringUtils.schemaTypeOrNull(record.valueSchema())));
            }
        };
    }

    static RecordValidator requiresKey(JdbcSinkConfig config) {
        return record -> {
            Schema keySchema = record.keySchema();
            if (record.key() == null
                || keySchema == null
                || keySchema.type() != Type.STRUCT && !keySchema.type().isPrimitive()) {
                throw new ConnectException(
                    String.format(
                        "Sink connector '%s' is configured with '%s=%s' and '%s=%s' and"
                            + " therefore requires records with a non-null key and non-null"
                            + " Struct or primitive key schema, but found record at"
                            + " (topic='%s',partition=%d,offset=%d,timestamp=%d) with a %s"
                            + " key and %s key schema.",
                        config.connectorName(),
                        "delete.enabled",
                        config.deleteEnabled,
                        "pk.mode",
                        config.pkMode.toString().toLowerCase(),
                        record.topic(),
                        record.kafkaPartition(),
                        record.kafkaOffset(),
                        record.timestamp(),
                        StringUtils.valueTypeOrNull(record.key()),
                        StringUtils.schemaTypeOrNull(record.keySchema())));
            }
        };
    }
}

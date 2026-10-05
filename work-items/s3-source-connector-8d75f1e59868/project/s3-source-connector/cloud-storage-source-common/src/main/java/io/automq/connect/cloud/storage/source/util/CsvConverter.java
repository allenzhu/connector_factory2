package io.automq.connect.cloud.storage.source.util;

import io.automq.connect.cloud.storage.errorhandler.MalformedDataException;

import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.data.Values;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.function.BiFunction;

public class CsvConverter {
    private final String[] fieldNames;
    private final Schema valueSchema;
    private static final Logger log = LoggerFactory.getLogger(CsvConverter.class);
    private static final Map<Schema.Type, BiFunction<Schema, String, Object>> converterFunctions =
            new HashMap<Schema.Type, BiFunction<Schema, String, Object>>();
    private static final String UNDEFINED_FIELD_ERROR = "Field %s is not defined in the schema";
    private static final String NULL_STRING = "NULL";

    public CsvConverter(String[] fieldNames, Schema valueSchema) {
        this.fieldNames = fieldNames;
        this.valueSchema = valueSchema;
    }

    public SchemaAndValue toConnectData(String[] row) {
        if (row == null) {
            return new SchemaAndValue(null, null);
        }
        this.validateRow(row);
        Struct valueStruct = new Struct(this.valueSchema);
        for (int i = 0; i < this.fieldNames.length; ++i) {
            Field field;
            String fieldName = this.fieldNames[i];
            String input = row[i];
            if (NULL_STRING.equals(input)) {
                input = null;
            }
            if (null == (field = this.valueSchema.field(fieldName))) {
                throw new MalformedDataException(String.format(UNDEFINED_FIELD_ERROR, fieldName));
            }
            valueStruct.put(fieldName, this.convertTo(input, field.schema()));
        }
        return new SchemaAndValue(this.valueSchema, (Object) valueStruct);
    }

    private Object convertTo(String input, Schema schema) {
        if (input == null) {
            return null;
        }
        BiFunction<Schema, String, Object> converter = converterFunctions.get(schema.type());
        if (converter != null) {
            return converter.apply(schema, input);
        }
        log.warn(
                "No converter found for type {}, fallback to no converter", (Object) schema.type());
        return input;
    }

    private static Object convertToInt(Schema schema, String input) {
        if (schema.name() != null) {
            switch (schema.name()) {
                case "org.apache.kafka.connect.data.Date":
                {
                    return Date.toLogical((Schema) schema, (int) Integer.parseInt(input));
                }
                case "org.apache.kafka.connect.data.Time":
                {
                    return Time.toLogical((Schema) schema, (int) Integer.parseInt(input));
                }
            }
            return Values.convertToInteger((Schema) schema, (Object) input);
        }
        return Values.convertToInteger((Schema) schema, (Object) input);
    }

    private static Object convertToLong(Schema schema, String str) {
        if (schema.name() != null
                && schema.name().equals("org.apache.kafka.connect.data.Timestamp")) {
            return Timestamp.toLogical((Schema) schema, (long) Long.parseLong(str));
        }
        return Values.convertToLong((Schema) schema, (Object) str);
    }

    private void validateRow(String[] row) {
        if (row.length != this.fieldNames.length && row.length > 0) {
            throw new MalformedDataException(
                    String.format(
                            "Record with %d fields does not match the required schema with a"
                                    + " field-count of %d",
                            row.length, this.fieldNames.length));
        }
    }

    static {
        converterFunctions.put(Schema.Type.INT8, Values::convertToByte);
        converterFunctions.put(Schema.Type.INT16, Values::convertToShort);
        converterFunctions.put(Schema.Type.INT32, CsvConverter::convertToInt);
        converterFunctions.put(Schema.Type.INT64, CsvConverter::convertToLong);
        converterFunctions.put(Schema.Type.STRING, Values::convertToString);
        converterFunctions.put(Schema.Type.BOOLEAN, Values::convertToBoolean);
        converterFunctions.put(Schema.Type.FLOAT32, Values::convertToFloat);
        converterFunctions.put(Schema.Type.FLOAT64, Values::convertToDouble);
    }
}

package io.automq.connect.operations.http.json;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.automq.connect.utils.schema.FieldPath;
import io.automq.connect.utils.schema.PathMatcher;

import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Time;
import org.apache.kafka.connect.data.Timestamp;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.TimeZone;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.xml.bind.DatatypeConverter;

public class JsonParser {
    private static final Logger log = LoggerFactory.getLogger(JsonParser.class);
    private static final Pattern MALFORMED_DECIMAL_PATTERN = Pattern.compile("\\.[^\\d]");
    private static final Pattern MALFORMED_TIMEZONE_PATTERN = Pattern.compile("([+-](\\d{4}))");
    private static final Pattern TIMEZONE_PATTERN = Pattern.compile("(Z|([+-](\\d{2}):(\\d{2})))");
    private final PathMatcher skipFields = PathMatcher.matchAll();

    public SchemaAndValue parse(JsonNode node, JsonSchemaDetector detector) throws IOException {
        detector.examine(node);
        return this.parse(node, detector.schema());
    }

    public SchemaAndValue parse(JsonNode node, Schema schema) throws IOException {
        return this.parse(node, schema, null);
    }

    public SchemaAndValue parse(JsonNode node, Schema schema, FieldPath parentPath)
            throws IOException {
        Object value = null;
        if (node != null && !node.isNull()) {
            switch (schema.type()) {
                case INT8:
                    {
                        value = (byte) node.shortValue();
                        break;
                    }
                case INT16:
                    {
                        value = node.shortValue();
                        break;
                    }
                case INT32:
                    {
                        if ("org.apache.kafka.connect.data.Time".equals(schema.name())) {
                            if (node.isTextual()) {
                                Calendar calendar =
                                        DatatypeConverter.parseTime(
                                                (String) this.fixTime(node.textValue()));
                                calendar.setTimeZone(TimeZone.getTimeZone("UTC"));
                                value = calendar.getTime();
                                break;
                            }
                            value = Time.toLogical((Schema) schema, (int) node.intValue());
                            break;
                        }
                        if ("org.apache.kafka.connect.data.Date".equals(schema.name())) {
                            if (node.isTextual()) {
                                Calendar calendar =
                                        DatatypeConverter.parseDate(
                                                (String) this.fixDate(node.textValue()));
                                calendar.setTimeZone(TimeZone.getTimeZone("UTC"));
                                value = calendar.getTime();
                                break;
                            }
                            value = Date.toLogical((Schema) schema, (int) node.intValue());
                            break;
                        }
                        value = node.intValue();
                        break;
                    }
                case INT64:
                    {
                        if ("org.apache.kafka.connect.data.Timestamp".equals(schema.name())) {
                            if (node.isTextual()) {
                                value =
                                        DatatypeConverter.parseDateTime(
                                                        (String)
                                                                this.fixTimestamp(node.textValue()))
                                                .getTime();
                                break;
                            }
                            value = Timestamp.toLogical((Schema) schema, (long) node.longValue());
                            break;
                        }
                        value = node.longValue();
                        break;
                    }
                case FLOAT32:
                    {
                        value = Float.valueOf(node.floatValue());
                        break;
                    }
                case FLOAT64:
                    {
                        value = node.doubleValue();
                        break;
                    }
                case BOOLEAN:
                    {
                        value = node.booleanValue();
                        break;
                    }
                case STRING:
                    {
                        if (node.isTextual()) {
                            value = node.textValue();
                            break;
                        }
                        value = node.asText();
                        break;
                    }
                case BYTES:
                    {
                        if ("org.apache.kafka.connect.data.Decimal".equals(schema.name())
                                && node.isNumber()) {
                            value = node.numberValue();
                            if (value instanceof BigInteger) {
                                value = new BigDecimal(node.bigIntegerValue());
                                break;
                            }
                            if (value instanceof BigDecimal) {
                                value = node.decimalValue();
                                break;
                            }
                            throw new ConnectException("Unexpected value type " + node.getClass());
                        }
                        value = node.binaryValue();
                        break;
                    }
                case ARRAY:
                    {
                        ArrayNode array = (ArrayNode) node;
                        int index = 0;
                        ArrayList<Object> values = new ArrayList<Object>();
                        for (JsonNode element : array) {
                            SchemaAndValue schemaAndValue;
                            FieldPath elementPath;
                            if (!this.includeFieldAt(
                                            elementPath =
                                                    new FieldPath(
                                                            Integer.toString(index++), parentPath))
                                    || (schemaAndValue =
                                                    this.parse(
                                                            element,
                                                            schema.valueSchema(),
                                                            elementPath))
                                            == null) continue;
                            values.add(schemaAndValue.value());
                        }
                        value = values;
                        break;
                    }
                case MAP:
                    {
                        ObjectNode object = (ObjectNode) node;
                        Map<String, String> mapValues = new HashMap<String, String>();
                        Iterator<Map.Entry<String, JsonNode>> iter = object.fields();
                        while (iter.hasNext()) {
                            String fieldName;
                            FieldPath path;
                            Map.Entry<String, JsonNode> field = iter.next();
                            if (field == null
                                    || !this.includeFieldAt(
                                            path =
                                                    new FieldPath(
                                                            fieldName = field.getKey(),
                                                            parentPath))) continue;
                            JsonNode fieldValue = field.getValue();
                            String fieldStrValue = fieldValue != null ? fieldValue.asText() : null;
                            mapValues.put(fieldName, fieldStrValue);
                        }
                        value = mapValues;
                        break;
                    }
                case STRUCT:
                    {
                        ObjectNode object = (ObjectNode) node;
                        Struct struct = new Struct(schema);
                        Iterator<Map.Entry<String, JsonNode>> iter = object.fields();
                        while (iter.hasNext()) {
                            String fieldName;
                            FieldPath path;
                            Map.Entry<String, JsonNode> field = iter.next();
                            if (field == null
                                    || !this.includeFieldAt(
                                            path =
                                                    new FieldPath(
                                                            fieldName = field.getKey(),
                                                            parentPath))) continue;
                            JsonNode fieldValue = field.getValue();
                            Field schemaField = schema.field(field.getKey());
                            if (fieldValue == null || schemaField == null) continue;
                            Schema fieldSchema = schemaField.schema();
                            SchemaAndValue schemaAndValue =
                                    this.parse(fieldValue, fieldSchema, path);
                            struct.put(fieldName, schemaAndValue.value());
                        }
                        value = struct;
                        break;
                    }
            }
        }
        if (value == null && schema != null && schema.defaultValue() != null) {
            value = schema.defaultValue();
        }
        return new SchemaAndValue(schema, value);
    }

    private String fixDate(String date) {
        String fixed = date.trim();
        int yearDigits = fixed.indexOf(45);
        if (yearDigits >= 0 && yearDigits < 4) {
            int padChars = 4 - yearDigits;
            StringBuilder padded = new StringBuilder();
            for (int i = 0; i < padChars; ++i) {
                padded.append("0");
            }
            padded.append(fixed);
            fixed = padded.toString();
        }
        return fixed;
    }

    private String fixTime(String time) {
        Matcher matcher;
        String fixed = time.trim();
        if (MALFORMED_DECIMAL_PATTERN.matcher(fixed).find()) {
            fixed = fixed.replace(".", "");
        }
        if ((matcher = MALFORMED_TIMEZONE_PATTERN.matcher(fixed)).find()) {
            String timezone = matcher.group();
            fixed = fixed.replace(timezone, timezone.substring(0, 3) + ":" + timezone.substring(3));
        }
        if (!TIMEZONE_PATTERN.matcher(fixed).find()) {
            fixed = fixed + "Z";
        }
        return fixed;
    }

    private String fixTimestamp(String timestamp) {
        String fixed = timestamp.trim().replace("t", "T").replace(" ", "T");
        fixed = this.fixTime(this.fixDate(fixed));
        return fixed;
    }

    protected boolean includeFieldAt(FieldPath fieldPath) {
        return this.skipFields.matches(fieldPath);
    }

    public Object extractKey(Schema keySchema, Object value) {
        if (value == null) {
            return null;
        }
        if (keySchema.type() != Schema.Type.STRUCT) {
            throw new IllegalArgumentException(
                    "Unable to find a non-struct key schema " + keySchema);
        }
        Struct key = new Struct(keySchema);
        if (value instanceof Struct) {
            Struct valueStruct = (Struct) value;
            keySchema.fields().forEach(field -> key.put(field, valueStruct.get(field.name())));
            return key;
        }
        if (value instanceof Map) {
            Map valueMap = (Map) value;
            keySchema
                    .fields()
                    .forEach(
                            field -> {
                                String fieldName = field.name();
                                key.put(fieldName, valueMap.get(fieldName));
                            });
            return key;
        }
        throw new IllegalArgumentException(
                "Unable to find a key with " + keySchema + " in instance of " + value.getClass());
    }

    public Object extractKeyFromField(String keyField, Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Struct) {
            Struct valueStruct = (Struct) value;
            Field field = valueStruct.schema().field(keyField);
            return field == null ? null : valueStruct.get(field);
        }
        if (value instanceof Map) {
            Map valueMap = (Map) value;
            return valueMap.get(keyField);
        }
        throw new IllegalArgumentException(
                "Unable to find a key field in instance of " + value.getClass());
    }
}

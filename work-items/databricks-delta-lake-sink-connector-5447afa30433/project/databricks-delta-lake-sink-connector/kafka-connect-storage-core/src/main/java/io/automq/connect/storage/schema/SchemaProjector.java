package io.automq.connect.storage.schema;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.SchemaProjectorException;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public class SchemaProjector {
    private static final Set<AbstractMap.SimpleImmutableEntry<Schema.Type, Schema.Type>>
            promotable = new HashSet<AbstractMap.SimpleImmutableEntry<Schema.Type, Schema.Type>>();

    public static Object project(Schema source, Object record, Schema target)
            throws SchemaProjectorException {
        SchemaProjector.checkMaybeCompatible(source, target);
        if (source.isOptional() && !target.isOptional()) {
            if (target.defaultValue() != null) {
                if (record != null) {
                    return SchemaProjector.projectRequiredSchema(source, record, target);
                }
                return target.defaultValue();
            }
            throw new SchemaProjectorException(
                    "Writer schema is optional, however, target schema does not provide a default"
                            + " value.");
        }
        if (record != null) {
            return SchemaProjector.projectRequiredSchema(source, record, target);
        }
        return null;
    }

    private static Object projectRequiredSchema(Schema source, Object record, Schema target)
            throws SchemaProjectorException {
        switch (target.type()) {
            case INT8:
            case INT16:
            case INT32:
            case INT64:
            case FLOAT32:
            case FLOAT64:
            case BOOLEAN:
            case BYTES:
            case STRING:
            {
                return SchemaProjector.projectPrimitive(source, record, target);
            }
            case STRUCT:
            {
                return SchemaProjector.projectStruct(source, (Struct) record, target);
            }
            case ARRAY:
            {
                return SchemaProjector.projectArray(source, record, target);
            }
            case MAP:
            {
                return SchemaProjector.projectMap(source, record, target);
            }
        }
        return null;
    }

    private static Object projectStruct(Schema source, Struct sourceStruct, Schema target)
            throws SchemaProjectorException {
        Struct targetStruct = new Struct(target);
        for (Field targetField : target.fields()) {
            String fieldName = targetField.name();
            Field sourceField = source.field(fieldName);
            if (sourceField != null) {
                Object sourceFieldValue = sourceStruct.get(fieldName);
                try {
                    Object targetFieldValue =
                            SchemaProjector.project(
                                    sourceField.schema(), sourceFieldValue, targetField.schema());
                    targetStruct.put(fieldName, targetFieldValue);
                    continue;
                } catch (SchemaProjectorException e) {
                    throw new SchemaProjectorException("Error projecting " + sourceField.name(), e);
                }
            }
            if (targetField.schema().isOptional()) continue;
            if (targetField.schema().defaultValue() != null) {
                targetStruct.put(fieldName, targetField.schema().defaultValue());
                continue;
            }
            throw new SchemaProjectorException(
                    "Required field `" + fieldName + "` is missing from source schema: " + source);
        }
        return targetStruct;
    }

    private static void checkMaybeCompatible(Schema source, Schema target) {
        if (source.type() != target.type()
                && !SchemaProjector.isPromotable(source.type(), target.type())) {
            throw new SchemaProjectorException(
                    "Schema type mismatch. source type: "
                            + (Object) ((Object) source.type())
                            + " and target type: "
                            + (Object) ((Object) target.type()));
        }
        if (!Objects.equals(source.name(), target.name())) {
            throw new SchemaProjectorException(
                    "Schema name mismatch. source name: "
                            + source.name()
                            + " and target name: "
                            + target.name());
        }
        if (source.parameters() != null && target.parameters() != null) {
            Map<String, String> sourceParameters =
                    SchemaProjector.filterMetadataParameters(source.parameters());
            Map<String, String> targetParameters =
                    SchemaProjector.filterMetadataParameters(target.parameters());
            if (SchemaProjector.isEnumSchema(source) && SchemaProjector.isEnumSchema(target)) {
                if (!targetParameters.entrySet().containsAll(sourceParameters.entrySet())) {
                    throw new SchemaProjectorException(
                            "Schema parameters mismatch. Source parameter: "
                                    + source.parameters()
                                    + " is not a subset of target parameters: "
                                    + target.parameters());
                }
            } else if (!Objects.equals(sourceParameters, targetParameters)) {
                throw new SchemaProjectorException(
                        "Schema parameters not equal. source parameters: "
                                + source.parameters()
                                + " and target parameters: "
                                + target.parameters());
            }
        }
    }

    static Map<String, String> filterMetadataParameters(Map<String, String> parameters) {
        if (parameters == null || parameters.isEmpty()) {
            return new HashMap<String, String>();
        }
        HashMap<String, String> filtered = new HashMap<String, String>(parameters);
        filtered.remove("connect.record.doc");
        filtered.remove("connect.record.aliases");
        filtered.remove("connect.record.namespace");
        filtered.entrySet()
                .removeIf(
                        entry ->
                                ((String) entry.getKey())
                                        .startsWith("io.confluent.connect.avro.field.doc."));
        return filtered;
    }

    static boolean isEnumSchema(Schema schema) {
        return schema.parameters() != null
                && (schema.parameters().containsKey("org.apache.kafka.connect.data.Enum")
                || schema.parameters().containsKey("io.confluent.connect.avro.Enum")
                || schema.parameters().containsKey("io.confluent.connect.protobuf.Enum"));
    }

    private static Object projectArray(Schema source, Object record, Schema target)
            throws SchemaProjectorException {
        List array = (List) record;
        ArrayList<Object> retArray = new ArrayList<Object>();
        for (Object entry : array) {
            retArray.add(
                    SchemaProjector.project(source.valueSchema(), entry, target.valueSchema()));
        }
        return retArray;
    }

    private static Object projectMap(Schema source, Object record, Schema target)
            throws SchemaProjectorException {
        Map<?, ?> map = (Map<?, ?>) record;
        HashMap<Object, Object> retMap = new HashMap<Object, Object>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            Object key = entry.getKey();
            Object value = entry.getValue();
            Object retKey = SchemaProjector.project(source.keySchema(), key, target.keySchema());
            Object retValue =
                    SchemaProjector.project(source.valueSchema(), value, target.valueSchema());
            retMap.put(retKey, retValue);
        }
        return retMap;
    }

    private static Object projectPrimitive(Schema source, Object record, Schema target)
            throws SchemaProjectorException {
        Object result;
        assert (source.type().isPrimitive());
        assert (target.type().isPrimitive());
        if (SchemaProjector.isPromotable(source.type(), target.type())
                && record instanceof Number) {
            Number numberRecord = (Number) record;
            switch (target.type()) {
                case INT8:
                {
                    result = numberRecord.byteValue();
                    break;
                }
                case INT16:
                {
                    result = numberRecord.shortValue();
                    break;
                }
                case INT32:
                {
                    result = numberRecord.intValue();
                    break;
                }
                case INT64:
                {
                    result = numberRecord.longValue();
                    break;
                }
                case FLOAT32:
                {
                    result = Float.valueOf(numberRecord.floatValue());
                    break;
                }
                case FLOAT64:
                {
                    result = numberRecord.doubleValue();
                    break;
                }
                default:
                {
                    throw new SchemaProjectorException("Not promotable type.");
                }
            }
        } else {
            result = record;
        }
        return result;
    }

    private static boolean isPromotable(Schema.Type sourceType, Schema.Type targetType) {
        return promotable.contains(
                new AbstractMap.SimpleImmutableEntry<Schema.Type, Schema.Type>(
                        sourceType, targetType));
    }

    static {
        Schema.Type[] promotableTypes =
                new Schema.Type[]{
                        Schema.Type.INT8,
                        Schema.Type.INT16,
                        Schema.Type.INT32,
                        Schema.Type.INT64,
                        Schema.Type.FLOAT32,
                        Schema.Type.FLOAT64
                };
        for (int i = 0; i < promotableTypes.length; ++i) {
            for (int j = i; j < promotableTypes.length; ++j) {
                promotable.add(
                        new AbstractMap.SimpleImmutableEntry<Schema.Type, Schema.Type>(
                                promotableTypes[i], promotableTypes[j]));
            }
        }
    }
}

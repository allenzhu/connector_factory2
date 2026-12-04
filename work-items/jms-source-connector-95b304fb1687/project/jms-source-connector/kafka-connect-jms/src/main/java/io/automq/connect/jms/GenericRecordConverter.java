package io.automq.connect.jms;

import io.automq.connect.jms.core.source.BaseJmsSourceConnectorConfig;
import io.automq.connect.jms.core.source.RecordConverter;

import org.apache.kafka.connect.data.Struct;
import org.apache.qpid.proton.amqp.Binary;
import org.apache.qpid.proton.amqp.Decimal128;
import org.apache.qpid.proton.amqp.Decimal32;
import org.apache.qpid.proton.amqp.Decimal64;
import org.apache.qpid.proton.amqp.Symbol;
import org.apache.qpid.proton.amqp.UnsignedByte;
import org.apache.qpid.proton.amqp.UnsignedInteger;
import org.apache.qpid.proton.amqp.UnsignedLong;
import org.apache.qpid.proton.amqp.UnsignedShort;

import java.util.Optional;

public class GenericRecordConverter extends RecordConverter {
    public GenericRecordConverter(BaseJmsSourceConnectorConfig config) {
        super(config);
    }

    protected Optional<Struct> propertyValueStruct(String messageID, Object propertyValue) {
        String type;
        Struct propertyStruct = new Struct(this.propertyValueSchema);
        if (propertyValue == null) {
            type = "null-value";
        } else if (propertyValue instanceof Boolean) {
            type = "boolean";
        } else if (propertyValue instanceof Byte) {
            type = "byte";
        } else if (propertyValue instanceof Short) {
            type = "short";
        } else if (propertyValue instanceof Integer) {
            type = "integer";
        } else if (propertyValue instanceof Long) {
            type = "long";
        } else if (propertyValue instanceof Float) {
            type = "float";
        } else if (propertyValue instanceof Double) {
            type = "double";
        } else if (propertyValue instanceof String) {
            type = "string";
        } else if (propertyValue instanceof UnsignedByte) {
            type = "byte";
            propertyValue = ((UnsignedByte) propertyValue).byteValue();
        } else if (propertyValue instanceof UnsignedShort) {
            type = "short";
            propertyValue = ((UnsignedShort) propertyValue).shortValue();
        } else if (propertyValue instanceof UnsignedInteger) {
            type = "integer";
            propertyValue = ((UnsignedInteger) propertyValue).intValue();
        } else if (propertyValue instanceof UnsignedLong) {
            type = "long";
            propertyValue = ((UnsignedLong) propertyValue).longValue();
        } else if (propertyValue instanceof Decimal32) {
            type = "float";
            propertyValue = Float.valueOf(((Decimal32) propertyValue).floatValue());
        } else if (propertyValue instanceof Decimal64) {
            type = "double";
            propertyValue = ((Decimal64) propertyValue).doubleValue();
        } else if (propertyValue instanceof Decimal128) {
            type = "double";
            propertyValue = ((Decimal128) propertyValue).doubleValue();
        } else if (propertyValue instanceof Symbol) {
            type = "string";
            propertyValue = propertyValue.toString();
        } else if (propertyValue instanceof Binary) {
            type = "bytes";
            propertyValue = ((Binary) propertyValue).getArray();
        } else {
            if (!this.unsupportedTypes.contains(propertyValue.getClass())) {
                log.warn(
                        "record('{}') - Skipping propertyValue of unknown type '{}'.",
                        (Object) messageID,
                        propertyValue.getClass());
                this.unsupportedTypes.add(propertyValue.getClass());
            }
            return Optional.empty();
        }
        log.trace(
                "record('{}') - Setting field('{}') to '{}'.",
                new Object[]{messageID, "propertyType", type});
        propertyStruct.put("propertyType", (Object) type);
        if (propertyValue != null) {
            log.trace(
                    "record('{}') - Setting field('{}') with value.",
                    (Object) messageID,
                    (Object) type);
            propertyStruct.put(type, propertyValue);
        }
        return Optional.ofNullable(propertyStruct);
    }
}

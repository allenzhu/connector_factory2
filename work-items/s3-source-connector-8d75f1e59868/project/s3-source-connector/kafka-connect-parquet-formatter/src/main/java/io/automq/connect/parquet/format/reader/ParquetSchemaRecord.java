package io.automq.connect.parquet.format.reader;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;

public class ParquetSchemaRecord {
    private GenericData.Record record;
    private Schema avroSchema;

    public ParquetSchemaRecord(GenericData.Record record, Schema avroSchema) {
        this.record = record;
        this.avroSchema = avroSchema;
    }

    public GenericData.Record getRecord() {
        return this.record;
    }

    public Schema getAvroSchema() {
        return this.avroSchema;
    }
}

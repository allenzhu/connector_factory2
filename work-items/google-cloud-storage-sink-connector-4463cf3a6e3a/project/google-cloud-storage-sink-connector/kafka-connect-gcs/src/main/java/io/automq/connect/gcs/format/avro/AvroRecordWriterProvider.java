package io.automq.connect.gcs.format.avro;

import io.confluent.connect.avro.AvroData;
import io.automq.connect.gcs.GcsSinkConnectorConfig;
import io.automq.connect.gcs.format.GcsRetriableRecordWriter;
import io.automq.connect.gcs.format.IORecordWriter;
import io.automq.connect.gcs.storage.GcsOutputStream;
import io.automq.connect.gcs.storage.GcsStorage;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.kafka.serializers.NonRecordContainer;
import java.io.IOException;
import java.io.OutputStream;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.DatumWriter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AvroRecordWriterProvider implements RecordWriterProvider<GcsSinkConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(AvroRecordWriterProvider.class);
    private static final String EXTENSION = ".avro";
    private final GcsStorage storage;
    private final AvroData avroData;

    AvroRecordWriterProvider(GcsStorage storage, AvroData avroData) {
        this.storage = storage;
        this.avroData = avroData;
    }

    public String getExtension() {
        return EXTENSION;
    }

    public RecordWriter getRecordWriter(final GcsSinkConnectorConfig conf, final String filename) {
        return new GcsRetriableRecordWriter(new IORecordWriter(){
            final DataFileWriter<Object> writer = new DataFileWriter((DatumWriter)new GenericDatumWriter());
            org.apache.kafka.connect.data.Schema schema = null;
            GcsOutputStream gcsOS;

            @Override
            public void write(SinkRecord record) throws IOException {
                if (this.schema == null) {
                    this.schema = record.valueSchema();
                    log.info(
                        "Opening record writer for topic-partition {}-{} at offset {}",
                        new Object[]{
                            record.topic(),
                            record.kafkaPartition(),
                            record.kafkaOffset()
                        }
                    );
                    this.gcsOS = AvroRecordWriterProvider.this.storage.create(filename, true);
                    Schema avroSchema = AvroRecordWriterProvider.this.avroData.fromConnectSchema(this.schema);
                    this.writer.setCodec(CodecFactory.fromString((String)conf.getAvroCodec()));
                    this.writer.create(avroSchema, (OutputStream)((Object)this.gcsOS));
                }
                log.trace("Sink record: {}", (Object)record);
                Object value = AvroRecordWriterProvider.this.avroData.fromConnectData(this.schema, record.value());
                if (value instanceof NonRecordContainer) {
                    value = ((NonRecordContainer)value).getValue();
                }
                this.writer.append(value);
            }

            @Override
            public void commit() throws IOException {
                this.writer.flush();
                this.gcsOS.commit();
                this.writer.close();
            }

            @Override
            public void close() throws IOException {
                this.writer.close();
            }
        });
    }
}

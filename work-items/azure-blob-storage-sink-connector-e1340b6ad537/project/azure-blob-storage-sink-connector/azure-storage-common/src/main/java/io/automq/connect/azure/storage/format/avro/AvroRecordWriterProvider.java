package io.automq.connect.azure.storage.format.avro;

import io.confluent.connect.avro.AvroData;
import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;
import io.confluent.kafka.serializers.NonRecordContainer;
import java.io.IOException;
import java.io.OutputStream;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AvroRecordWriterProvider implements RecordWriterProvider<AzureStorageSinkConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(AvroRecordWriterProvider.class);
    private static final String EXTENSION = ".avro";
    private final AzureStorage storage;
    private final AvroData avroData;

    AvroRecordWriterProvider(AzureStorage storage, AvroData avroData) {
        this.storage = storage;
        this.avroData = avroData;
    }

    @Override
    public String getExtension() {
        return ".avro";
    }

    public RecordWriter getRecordWriter(final AzureStorageSinkConnectorConfig conf, final String filename) {
        return new RecordWriter() {
            final DataFileWriter<Object> writer = new DataFileWriter(new GenericDatumWriter());
            Schema schema = null;
            OutputStream azBlobOutputStream;

            @Override
            public void write(SinkRecord record) {
                if (this.schema == null) {
                    this.schema = record.valueSchema();

                    try {
                        AvroRecordWriterProvider.log.info("Opening record writer for a new object");
                        this.azBlobOutputStream = AvroRecordWriterProvider.this.storage.create(filename, true);
                        org.apache.avro.Schema avroSchema = AvroRecordWriterProvider.this.avroData
                            .fromConnectSchema(this.schema);
                        this.writer.setCodec(CodecFactory.fromString(conf.getAvroCodec()));
                        this.writer.create(avroSchema, this.azBlobOutputStream);
                    } catch (IOException e) {
                        throw new ConnectException(e);
                    }
                }

                Object value = AvroRecordWriterProvider.this.avroData.fromConnectData(this.schema, record.value());

                try {
                    if (value instanceof NonRecordContainer) {
                        value = ((NonRecordContainer)value).getValue();
                    }

                    this.writer.append(value);
                } catch (IOException e) {
                    throw new ConnectException(e);
                }
            }

            @Override
            public void commit() {
                AvroRecordWriterProvider.log.debug("Committing");

                try {
                    this.writer.flush();
                    AvroRecordWriterProvider.this.storage.commit(this.azBlobOutputStream);
                    this.writer.close();
                } catch (IOException e) {
                    throw new ConnectException(e);
                }
            }

            @Override
            public void close() {
                AvroRecordWriterProvider.log.debug("Closing writer");

                try {
                    this.writer.close();
                } catch (IOException e) {
                    throw new ConnectException(e);
                }
            }
        };
    }
}

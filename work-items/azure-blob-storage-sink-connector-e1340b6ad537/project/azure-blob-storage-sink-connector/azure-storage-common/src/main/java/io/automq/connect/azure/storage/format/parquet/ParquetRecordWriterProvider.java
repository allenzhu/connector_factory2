package io.automq.connect.azure.storage.format.parquet;

import io.confluent.connect.avro.AvroData;
import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageOutputStream;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;
import java.io.IOException;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.avro.AvroParquetWriter.Builder;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.ParquetFileWriter.Mode;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ParquetRecordWriterProvider implements RecordWriterProvider<AzureStorageSinkConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(ParquetRecordWriterProvider.class);
    private static final String EXTENSION = ".parquet";
    private static final int PAGE_SIZE = 65536;
    private final AzureStorage storage;
    private final AvroData avroData;

    ParquetRecordWriterProvider(AzureStorage storage, AvroData avroData) {
        this.storage = storage;
        this.avroData = avroData;
    }

    @Override
    public String getExtension() {
        return this.storage.conf().parquetCompressionCodecName().getExtension() + ".parquet";
    }

    public RecordWriter getRecordWriter(AzureStorageSinkConnectorConfig conf, final String filename) {
        return new RecordWriter() {
            Schema schema;
            ParquetWriter<GenericRecord> writer;
            ParquetRecordWriterProvider.AzureParquetOutputFile azureParquetOutputFile;

            @Override
            public void write(SinkRecord record) {
                if (this.schema == null) {
                    this.schema = record.valueSchema();

                    try {
                        ParquetRecordWriterProvider.log.debug("Opening record writer for: {}", filename);
                        org.apache.avro.Schema avroSchema = ParquetRecordWriterProvider.this.avroData
                            .fromConnectSchema(this.schema);
                        this.azureParquetOutputFile = new ParquetRecordWriterProvider.AzureParquetOutputFile(
                            ParquetRecordWriterProvider.this.storage, filename
                        );
                        this.writer = ((Builder)((Builder)((Builder)((Builder)AvroParquetWriter.builder(
                            this.azureParquetOutputFile
                        )
                            .withSchema(avroSchema)
                            .withWriteMode(Mode.OVERWRITE))
                            .withDictionaryEncoding(true))
                            .withCompressionCodec(
                                ParquetRecordWriterProvider.this.storage.conf().parquetCompressionCodecName()
                            ))
                            .withPageSize(65536))
                            .build();
                    } catch (IOException e) {
                        throw new ConnectException(e);
                    }
                }

                ParquetRecordWriterProvider.log
                    .trace(
                        "Writing record from topic:{}; partition:{}; offset: {} to {}",
                        new Object[]{record.topic(), record.kafkaPartition(), record.kafkaOffset(), filename}
                    );
                Object value = ParquetRecordWriterProvider.this.avroData.fromConnectData(this.schema, record.value());

                try {
                    this.writer.write((GenericRecord)value);
                } catch (IOException e) {
                    throw new ConnectException(e);
                }
            }

            @Override
            public void close() {
                try {
                    if (this.writer != null) {
                        this.writer.close();
                    }
                } catch (IOException e) {
                    throw new ConnectException(e);
                }
            }

            @Override
            public void commit() {
                try {
                    this.azureParquetOutputFile.out.setCommit();
                    if (this.writer != null) {
                        this.writer.close();
                    }
                } catch (IOException e) {
                    throw new ConnectException(e);
                }
            }
        };
    }

    private static class AzureParquetOutputFile implements OutputFile {
        private static final int DEFAULT_BLOCK_SIZE = 0;
        private final AzureStorage storage;
        private final String filename;
        private AzureStorageOutputStream out;

        AzureParquetOutputFile(AzureStorage storage, String filename) {
            this.storage = storage;
            this.filename = filename;
        }

        public PositionOutputStream create(long blockSizeHint) {
            this.out = this.storage.create(this.filename, true);
            return this.out;
        }

        public PositionOutputStream createOrOverwrite(long blockSizeHint) {
            return this.create(blockSizeHint);
        }

        public boolean supportsBlockSize() {
            return false;
        }

        public long defaultBlockSize() {
            return 0L;
        }
    }
}

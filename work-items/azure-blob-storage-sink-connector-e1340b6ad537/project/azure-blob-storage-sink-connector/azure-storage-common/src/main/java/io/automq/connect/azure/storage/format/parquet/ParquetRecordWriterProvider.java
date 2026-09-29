package io.automq.connect.azure.storage.format.parquet;

import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageOutputStream;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.confluent.connect.avro.AvroData;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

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
        return ((AzureStorageSinkConnectorConfig) this.storage.conf())
                .parquetCompressionCodecName()
                .getExtension()
                + EXTENSION;
    }

    @Override
    public RecordWriter getRecordWriter(
            AzureStorageSinkConnectorConfig conf, final String filename) {
        return new RecordWriter() {
            org.apache.kafka.connect.data.Schema schema;
            ParquetWriter<GenericRecord> writer;
            AzureParquetOutputFile azureParquetOutputFile;

            @Override
            public void write(SinkRecord record) {
                if (this.schema == null) {
                    this.schema = record.valueSchema();
                    try {
                        log.debug("Opening record writer for: {}", (Object) filename);
                        Schema avroSchema =
                                ParquetRecordWriterProvider.this.avroData.fromConnectSchema(
                                        this.schema);
                        this.azureParquetOutputFile =
                                new AzureParquetOutputFile(
                                        ParquetRecordWriterProvider.this.storage, filename);
                        this.writer =
                                ((AvroParquetWriter.Builder)
                                        ((AvroParquetWriter.Builder)
                                                ((AvroParquetWriter.Builder)
                                                        ((AvroParquetWriter
                                                                .Builder)
                                                                AvroParquetWriter
                                                                        .builder(
                                                                                this
                                                                                        .azureParquetOutputFile)
                                                                        .withSchema(
                                                                                avroSchema)
                                                                        .withWriteMode(
                                                                                ParquetFileWriter
                                                                                        .Mode
                                                                                        .OVERWRITE))
                                                                .withDictionaryEncoding(
                                                                        true))
                                                        .withCompressionCodec(
                                                                ((AzureStorageSinkConnectorConfig)
                                                                        ParquetRecordWriterProvider
                                                                                .this
                                                                                .storage
                                                                                .conf())
                                                                        .parquetCompressionCodecName()))
                                                .withPageSize(65536))
                                        .build();
                    } catch (IOException e) {
                        throw new ConnectException((Throwable) e);
                    }
                }
                log.trace(
                        "Writing record from topic:{}; partition:{}; offset: {} to {}",
                        record.topic(),
                        record.kafkaPartition(),
                        record.kafkaOffset(),
                        filename);
                Object value =
                        ParquetRecordWriterProvider.this.avroData.fromConnectData(
                                this.schema, record.value());
                try {
                    this.writer.write((GenericRecord) value);
                } catch (IOException e) {
                    throw new ConnectException((Throwable) e);
                }
            }

            @Override
            public void close() {
                try {
                    if (this.writer != null) {
                        this.writer.close();
                    }
                } catch (IOException e) {
                    throw new ConnectException((Throwable) e);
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
                    throw new ConnectException((Throwable) e);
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

        @Override
        public PositionOutputStream create(long blockSizeHint) {
            this.out = this.storage.create(this.filename, true);
            return this.out;
        }

        @Override
        public PositionOutputStream createOrOverwrite(long blockSizeHint) {
            return this.create(blockSizeHint);
        }

        @Override
        public boolean supportsBlockSize() {
            return false;
        }

        @Override
        public long defaultBlockSize() {
            return 0L;
        }
    }
}

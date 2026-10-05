package io.automq.connect.gcs.format.parquet;

import io.automq.connect.gcs.GcsSinkConnectorConfig;
import io.automq.connect.gcs.format.GcsRetriableRecordWriter;
import io.automq.connect.gcs.format.IORecordWriter;
import io.automq.connect.gcs.storage.GcsParquetOutputStream;
import io.automq.connect.gcs.storage.GcsStorage;
import io.confluent.connect.avro.AvroData;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;
import java.io.IOException;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ParquetRecordWriterProvider implements RecordWriterProvider<GcsSinkConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(ParquetRecordWriterProvider.class);
    private static final String EXTENSION = ".parquet";
    private static final int PAGE_SIZE = 65536;
    private final GcsStorage storage;
    private final AvroData avroData;

    ParquetRecordWriterProvider(GcsStorage storage, AvroData avroData) {
        this.storage = storage;
        this.avroData = avroData;
    }

    public String getExtension() {
        return this.storage.conf().parquetCompressionCodecName().getExtension() + EXTENSION;
    }

    public RecordWriter getRecordWriter(GcsSinkConnectorConfig conf, final String filename) {
        return new GcsRetriableRecordWriter(new IORecordWriter(){
            org.apache.kafka.connect.data.Schema schema = null;
            ParquetWriter<GenericRecord> writer;
            GcsParquetOutputFile gcsParquetOutputFile;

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
                    Schema avroSchema = ParquetRecordWriterProvider.this.avroData.fromConnectSchema(this.schema);
                    this.gcsParquetOutputFile = new GcsParquetOutputFile(
                        ParquetRecordWriterProvider.this.storage,
                        filename
                    );
                    this.writer = AvroParquetWriter.<GenericRecord>builder((OutputFile)this.gcsParquetOutputFile)
                                                   .withSchema(avroSchema)
                                                   .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                                                   .withDictionaryEncoding(true)
                                                   .withCompressionCodec(
                                                       ParquetRecordWriterProvider.this.storage.conf()
                                                                                               .parquetCompressionCodecName()
                                                   )
                                                   .withPageSize(PAGE_SIZE)
                                                   .build();
                }
                GenericRecord value = (GenericRecord)ParquetRecordWriterProvider.this.avroData.fromConnectData(
                    this.schema,
                    record.value()
                );
                this.writer.write(value);
            }

            @Override
            public void close() throws IOException {
                this.writer.close();
            }

            @Override
            public void commit() throws IOException {
                this.gcsParquetOutputFile.gcsOut.setCommit();
                if (this.writer != null) {
                    this.writer.close();
                }
            }
        });
    }

    private static class GcsParquetOutputFile implements OutputFile {
        private static final int DEFAULT_BLOCK_SIZE = 0;
        private GcsStorage storage;
        private String filename;
        private GcsParquetOutputStream gcsOut;

        GcsParquetOutputFile(GcsStorage storage, String filename) {
            this.storage = storage;
            this.filename = filename;
        }

        public PositionOutputStream create(long blockSizeHint) {
            this.gcsOut = (GcsParquetOutputStream)this.storage.create(this.filename, true);
            return this.gcsOut;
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

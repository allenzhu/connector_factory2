package io.automq.connect.gcs.format.bytearray;

import io.automq.connect.gcs.GcsSinkConnectorConfig;
import io.automq.connect.gcs.format.GcsRetriableRecordWriter;
import io.automq.connect.gcs.format.IORecordWriter;
import io.automq.connect.gcs.storage.GcsOutputStream;
import io.automq.connect.gcs.storage.GcsStorage;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.connect.converters.ByteArrayConverter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ByteArrayRecordWriterProvider implements RecordWriterProvider<GcsSinkConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(ByteArrayRecordWriterProvider.class);
    private final GcsStorage storage;
    private final ByteArrayConverter converter;
    private final String extension;
    private final byte[] lineSeparatorBytes;

    ByteArrayRecordWriterProvider(GcsStorage storage, ByteArrayConverter converter) {
        this.storage = storage;
        this.converter = converter;
        this.extension = storage.conf().getByteArrayExtension();
        this.lineSeparatorBytes = storage.conf().getFormatByteArrayLineSeparator().getBytes(StandardCharsets.UTF_8);
    }

    public String getExtension() {
        return this.extension + this.storage.conf().getCompressionType().extension;
    }

    public RecordWriter getRecordWriter(GcsSinkConnectorConfig conf, final String filename) {
        return new GcsRetriableRecordWriter(new IORecordWriter(){
            final GcsOutputStream gcsOS;
            final OutputStream gcsOutWrapper;
            {
                this.gcsOS = ByteArrayRecordWriterProvider.this.storage.create(filename, true);
                this.gcsOutWrapper = this.gcsOS.wrapForCompression();
            }

            @Override
            public void write(SinkRecord record) throws IOException {
                log.trace("Sink record: {}", (Object)record);
                byte[] bytes = ByteArrayRecordWriterProvider.this.converter.fromConnectData(
                    record.topic(),
                    record.valueSchema(),
                    record.value()
                );
                this.gcsOutWrapper.write(bytes);
                this.gcsOutWrapper.write(ByteArrayRecordWriterProvider.this.lineSeparatorBytes);
            }

            @Override
            public void commit() throws IOException {
                this.gcsOS.commit();
                this.gcsOutWrapper.close();
            }

            @Override
            public void close() {
            }
        });
    }
}

package io.automq.connect.azure.storage.format.bytearray;

import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageOutputStream;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.storage.Converter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

public class ByteArrayRecordWriterProvider implements RecordWriterProvider<AzureStorageSinkConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(ByteArrayRecordWriterProvider.class);
    private final AzureStorage<? extends AzureStorageSinkConnectorConfig, ?> storage;
    private final Converter converter;
    private final String extension;
    private final byte[] lineSeparatorBytes;

    ByteArrayRecordWriterProvider(
        AzureStorage<? extends AzureStorageSinkConnectorConfig, ?> storage,
        Converter converter) {
        this.storage = storage;
        this.converter = converter;
        this.extension = ((AzureStorageSinkConnectorConfig) storage.conf()).byteArrayExtension();
        this.lineSeparatorBytes =
            ((AzureStorageSinkConnectorConfig) storage.conf())
                                                              .formatByteArrayLineSeparator()
                                                              .getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public String getExtension() {
        return this.extension
            + ((AzureStorageSinkConnectorConfig) this.storage.conf())
                                                                 .compressionType()
            .extension;
    }

    @Override
    public RecordWriter getRecordWriter(
        AzureStorageSinkConnectorConfig conf, final String filename) {
        return new RecordWriter() {
            final OutputStream azureOutputStream;
            final OutputStream compressedWrapper;

            {
                this.azureOutputStream =
                    ByteArrayRecordWriterProvider.this.storage.create(filename, true);
                this.compressedWrapper =
                    ((AzureStorageOutputStream) this.azureOutputStream).wrapForCompression();
            }

            @Override
            public void write(SinkRecord record) {
                try {
                    byte[] bytes =
                        ByteArrayRecordWriterProvider.this.converter.fromConnectData(
                            record.topic(), record.valueSchema(), record.value());
                    this.compressedWrapper.write(bytes);
                    this.compressedWrapper.write(
                        ByteArrayRecordWriterProvider.this.lineSeparatorBytes);
                } catch (IOException | DataException e) {
                    throw new ConnectException(e);
                }
            }

            @Override
            public void commit() {
                try {
                    ByteArrayRecordWriterProvider.this.storage.commit(this.azureOutputStream);
                } catch (IOException e) {
                    throw new ConnectException(e);
                }
            }

            @Override
            public void close() {
                try {
                    this.compressedWrapper.close();
                } catch (IOException e) {
                    throw new ConnectException(e);
                }
            }
        };
    }
}

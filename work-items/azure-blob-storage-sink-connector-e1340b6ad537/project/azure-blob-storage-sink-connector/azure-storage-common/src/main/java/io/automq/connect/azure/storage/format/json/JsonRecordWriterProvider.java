package io.automq.connect.azure.storage.format.json;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.AzureStorageOutputStream;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.storage.Converter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

public class JsonRecordWriterProvider implements RecordWriterProvider<AzureStorageSinkConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(JsonRecordWriterProvider.class);
    private static final String EXTENSION = ".json";
    private static final String LINE_SEPARATOR = System.lineSeparator();
    private static final byte[] LINE_SEPARATOR_BYTES =
        LINE_SEPARATOR.getBytes(StandardCharsets.UTF_8);
    private final AzureStorage<? extends AzureStorageSinkConnectorConfig, ?> storage;
    private final ObjectMapper mapper;
    private final Converter converter;

    JsonRecordWriterProvider(
        AzureStorage<? extends AzureStorageSinkConnectorConfig, ?> storage,
        Converter converter) {
        this.storage = storage;
        this.mapper = new ObjectMapper();
        this.converter = converter;
    }

    @Override
    public String getExtension() {
        return EXTENSION
            + ((AzureStorageSinkConnectorConfig) this.storage.conf())
                                                                 .compressionType()
            .extension;
    }

    @Override
    public RecordWriter getRecordWriter(
        AzureStorageSinkConnectorConfig conf, final String filename) {
        try {
            return new RecordWriter() {
                final OutputStream azureOutputStream;
                final OutputStream compressedWrapper;
                final JsonGenerator writer;

                {
                    this.azureOutputStream =
                        JsonRecordWriterProvider.this.storage.create(filename, true);
                    this.compressedWrapper =
                        ((AzureStorageOutputStream) this.azureOutputStream)
                                                                           .wrapForCompression();
                    this.writer =
                        JsonRecordWriterProvider.this
                            .mapper
                                   .getFactory()
                                   .createGenerator(this.compressedWrapper)
                                   .setRootValueSeparator(null);
                }

                @Override
                public void write(SinkRecord record) {
                    try {
                        Object value = record.value();
                        if (value instanceof Struct) {
                            byte[] rawJson =
                                JsonRecordWriterProvider.this.converter.fromConnectData(
                                    record.topic(), record.valueSchema(), value);
                            this.compressedWrapper.write(rawJson);
                            this.compressedWrapper.write(LINE_SEPARATOR_BYTES);
                        } else {
                            this.writer.writeObject(value);
                            this.writer.writeRaw(LINE_SEPARATOR);
                        }
                    } catch (IOException e) {
                        throw new ConnectException(e);
                    }
                }

                @Override
                public void commit() {
                    log.debug("Committing");
                    try {
                        this.writer.flush();
                        JsonRecordWriterProvider.this.storage.commit(this.azureOutputStream);
                        this.writer.close();
                    } catch (IOException e) {
                        throw new ConnectException(e);
                    }
                }

                @Override
                public void close() {
                    log.debug("Closing writer");
                    try {
                        this.writer.close();
                    } catch (IOException e) {
                        throw new ConnectException(e);
                    }
                }
            };
        } catch (IOException e) {
            throw new ConnectException(e);
        }
    }
}

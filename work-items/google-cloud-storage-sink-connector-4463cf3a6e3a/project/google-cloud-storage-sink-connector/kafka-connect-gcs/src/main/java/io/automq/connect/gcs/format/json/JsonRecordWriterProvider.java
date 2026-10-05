package io.automq.connect.gcs.format.json;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.automq.connect.gcs.GcsSinkConnectorConfig;
import io.automq.connect.gcs.format.GcsRetriableRecordWriter;
import io.automq.connect.gcs.format.IORecordWriter;
import io.automq.connect.gcs.storage.GcsOutputStream;
import io.automq.connect.gcs.storage.GcsStorage;
import io.automq.connect.gcs.util.GcsErrorUtils;
import io.confluent.connect.storage.format.RecordWriter;
import io.confluent.connect.storage.format.RecordWriterProvider;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class JsonRecordWriterProvider implements RecordWriterProvider<GcsSinkConnectorConfig> {
    private static final Logger log = LoggerFactory.getLogger(JsonRecordWriterProvider.class);
    private static final String EXTENSION = ".json";
    private static final String LINE_SEPARATOR = System.lineSeparator();
    private static final byte[] LINE_SEPARATOR_BYTES = LINE_SEPARATOR.getBytes(StandardCharsets.UTF_8);
    private final GcsStorage storage;
    private final ObjectMapper mapper;
    private final JsonConverter converter;

    JsonRecordWriterProvider(GcsStorage storage, JsonConverter converter) {
        this.storage = storage;
        this.mapper = new ObjectMapper();
        this.converter = converter;
    }

    public String getExtension() {
        return EXTENSION + this.storage.conf().getCompressionType().extension;
    }

    public RecordWriter getRecordWriter(GcsSinkConnectorConfig conf, final String filename) {
        try {
            return new GcsRetriableRecordWriter(new IORecordWriter(){
                final GcsOutputStream gcsOS;
                final OutputStream gcsOutWrapper;
                final JsonGenerator writer;
                {
                    this.gcsOS = JsonRecordWriterProvider.this.storage.create(filename, true);
                    this.gcsOutWrapper = this.gcsOS.wrapForCompression();
                    this.writer = JsonRecordWriterProvider.this.mapper.getFactory()
                                                                      .createGenerator(this.gcsOutWrapper)
                                                                      .setRootValueSeparator(null);
                }

                @Override
                public void write(SinkRecord record) throws IOException {
                    log.trace("Sink record: {}", (Object)record);
                    Object value = record.value();
                    if (value instanceof Struct) {
                        byte[] rawJson = JsonRecordWriterProvider.this.converter.fromConnectData(
                            record.topic(),
                            record.valueSchema(),
                            value
                        );
                        this.gcsOutWrapper.write(rawJson);
                        this.gcsOutWrapper.write(LINE_SEPARATOR_BYTES);
                    } else {
                        this.writer.writeObject(value);
                        this.writer.writeRaw(LINE_SEPARATOR);
                    }
                }

                @Override
                public void commit() throws IOException {
                    this.writer.flush();
                    this.gcsOS.commit();
                    this.gcsOutWrapper.close();
                }

                @Override
                public void close() throws IOException {
                    this.writer.close();
                }
            });
        }
        catch (IOException e) {
            GcsErrorUtils.throwConnectException(e);
            return null;
        }
    }
}

package io.automq.connect.cloud.storage.source.format;

import com.fasterxml.jackson.core.FormatFeature;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.automq.connect.cloud.storage.errorhandler.MalformedDataException;
import io.automq.connect.cloud.storage.source.StorageObjectFormat;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.util.Segment;
import io.automq.connect.cloud.storage.source.util.ValueOffset;

import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.json.JsonConverter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;

public class CloudStorageJsonFormat extends StorageObjectFormat {
    private static final Logger log = LoggerFactory.getLogger(CloudStorageJsonFormat.class);
    public static final String DEFAULT_JSON_EXTENSION = ".json";
    private static final String LINE_SEPARATOR = System.lineSeparator();
    private final JsonConverter jsonConverter;
    private final String extension;
    private final ObjectMapper mapper;
    private final StorageSourceConnectorConfig.Mode mode;
    private MappingIterator<JsonNode> reader;

    public CloudStorageJsonFormat(StorageSourceConnectorConfig config) {
        super(config);
        this.mode = config.mode();
        this.mapper = new ObjectMapper();
        this.jsonConverter = new JsonConverter();
        HashMap<String, Object> converterConfig = new HashMap<String, Object>();
        converterConfig.put("schemas.enable", config.isJsonSchemaEmbedded());
        converterConfig.put("schemas.cache.size", String.valueOf(config.getSchemaCacheSize()));
        this.jsonConverter.configure(converterConfig, false);
        this.extension = DEFAULT_JSON_EXTENSION;
    }

    @Override
    public String getExtension() {
        return this.extension;
    }

    @Override
    public ValueOffset extractRecord(InputStream content, long objectSize, long offset) {
        return this.mode == StorageSourceConnectorConfig.Mode.GENERIC
            ? this.extractWithGeneric(content, offset)
            : this.extractWithRestore(content, objectSize, offset);
    }

    private ValueOffset extractWithRestore(InputStream content, long objectSize, long offset) {
        log.trace("Attempting to extract next json record after offset {}", (Object) offset);
        Segment segment = this.readUntilSeparator(content, LINE_SEPARATOR, objectSize, offset);
        byte[] bytes = segment.getValue();
        SchemaAndValue schemaAndValue = this.jsonConverter.toConnectData("", bytes);
        return new ValueOffset(
            schemaAndValue, offset + (long) segment.getLength(), segment.isLast());
    }

    private ValueOffset extractWithGeneric(InputStream content, long offset) {
        if (offset == 0L) {
            try {
                this.reader =
                    this.mapper
                               .readerFor(JsonNode.class)
                               .with((FormatFeature) JsonReadFeature.ALLOW_NON_NUMERIC_NUMBERS)
                               .readValues(content);
            } catch (IOException e) {
                throw new MalformedDataException(
                    "Could not initialize JSON reader for input stream and offset "
                        + offset
                        + ". Cause: "
                        + e.getClass().getName());
            }
        }
        try {
            boolean isEof;
            log.trace("Attempting to extract next JSON record after offset {}", (Object) offset);
            JsonNode record = (JsonNode) this.reader.next();
            SchemaAndValue schemaAndValue =
                this.jsonConverter.toConnectData(
                    "", this.mapper.writeValueAsBytes((Object) record));
            boolean bl = isEof = !this.reader.hasNext();
            if (isEof) {
                this.reset();
            }
            return new ValueOffset(schemaAndValue, offset + 1L, isEof);
        } catch (IOException e) {
            try {
                this.reader.close();
            } catch (IOException ioe) {
                log.warn("Unable to close reader of JSON records", (Throwable) ioe);
            }
            throw new MalformedDataException(
                "Could not process next JSON record at offset "
                    + offset
                    + ". Cause: "
                    + e.getClass().getName());
        }
    }
}

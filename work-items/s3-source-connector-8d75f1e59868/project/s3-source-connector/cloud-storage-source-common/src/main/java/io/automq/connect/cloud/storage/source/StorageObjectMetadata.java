package io.automq.connect.cloud.storage.source;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.Objects;

@JsonSerialize(using = StorageObjectMetadata.StorageObjectMetadataSerializer.class)
@JsonDeserialize(using = StorageObjectMetadata.StorageObjectMetadataDeserializer.class)
public class StorageObjectMetadata implements Comparable<StorageObjectMetadata> {
    private static Logger log = LoggerFactory.getLogger(StorageSourceConnector.class);
    private String filePath;
    private Instant creationTime;
    private Long size;
    private Instant lastModifiedTime;
    public static final String FILE_PATH_KEY = "filePath";
    public static final String CREATION_TIME_KEY = "creationTime";

    public StorageObjectMetadata(String filePath, Instant creationTime) {
        this(filePath, creationTime, null, null);
    }

    public StorageObjectMetadata(String filePath, Instant creationTime, Long size) {
        this(filePath, creationTime, size, null);
    }

    public StorageObjectMetadata(
        String filePath, Instant creationTime, Long size, Instant lastModifiedTime) {
        this.filePath = filePath;
        this.creationTime = creationTime;
        this.size = size;
        this.lastModifiedTime = lastModifiedTime;
    }

    @Override
    public int compareTo(StorageObjectMetadata obj) {
        if (this.creationTime.compareTo(obj.creationTime) != 0) {
            return this.creationTime.compareTo(obj.creationTime);
        }
        return this.filePath.compareTo(obj.filePath);
    }

    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof StorageObjectMetadata)) {
            return false;
        }
        return this.compareTo((StorageObjectMetadata) obj) == 0;
    }

    public String filePath() {
        return this.filePath;
    }

    public Instant creationTime() {
        return this.creationTime;
    }

    public Long size() {
        return this.size;
    }

    public Instant lastModifiedTime() {
        return this.lastModifiedTime;
    }

    public void setSize(Long size) {
        this.size = size;
    }

    public void setLastModifiedTime(Instant lastModifiedTime) {
        this.lastModifiedTime = lastModifiedTime;
    }

    public int hashCode() {
        return Objects.hash(this.filePath, this.creationTime);
    }

    public static class StorageObjectMetadataSerializer extends StdSerializer<StorageObjectMetadata> {
        public StorageObjectMetadataSerializer() {
            this(null);
        }

        public StorageObjectMetadataSerializer(Class<StorageObjectMetadata> t) {
            super(t);
        }

        public void serialize(
            StorageObjectMetadata value, JsonGenerator jgen, SerializerProvider provider)
            throws IOException {
            jgen.writeStartObject();
            jgen.writeStringField(StorageObjectMetadata.FILE_PATH_KEY, value.filePath());
            jgen.writeStringField(
                StorageObjectMetadata.CREATION_TIME_KEY, value.creationTime().toString());
            jgen.writeEndObject();
        }
    }

    public static class StorageObjectMetadataDeserializer extends StdDeserializer<StorageObjectMetadata> {
        public StorageObjectMetadataDeserializer() {
            this(null);
        }

        public StorageObjectMetadataDeserializer(Class<?> vc) {
            super(vc);
        }

        public StorageObjectMetadata deserialize(JsonParser jp, DeserializationContext ctxt)
            throws IOException {
            JsonNode node = (JsonNode) jp.getCodec().readTree(jp);
            String filePath = node.get(StorageObjectMetadata.FILE_PATH_KEY).asText();
            Instant creationTime =
                Instant.from(
                    DateTimeFormatter.ISO_INSTANT.parse(
                        node.get(StorageObjectMetadata.CREATION_TIME_KEY).asText()));
            return new StorageObjectMetadata(filePath, creationTime);
        }
    }
}

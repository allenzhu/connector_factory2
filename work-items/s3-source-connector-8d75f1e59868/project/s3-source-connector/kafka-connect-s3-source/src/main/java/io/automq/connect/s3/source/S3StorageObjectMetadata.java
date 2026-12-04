package io.automq.connect.s3.source;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;

import io.automq.connect.cloud.storage.source.StorageObjectMetadata;

import java.io.IOException;
import java.time.Instant;
import java.time.format.DateTimeFormatter;

@JsonSerialize(using = S3StorageObjectMetadata.S3StorageObjectMetadataSerializer.class)
@JsonDeserialize(using = S3StorageObjectMetadata.S3ObjectStorageMetadataDeserializer.class)
public class S3StorageObjectMetadata extends StorageObjectMetadata {
    public S3StorageObjectMetadata(String filePath, Instant creationTime) {
        super(filePath, creationTime);
    }

    public S3StorageObjectMetadata(String filePath, Instant creationTime, Long size) {
        super(filePath, creationTime, size);
    }

    public S3StorageObjectMetadata(
        String filePath, Instant creationTime, Long size, Instant lastModifiedTime) {
        super(filePath, creationTime, size, lastModifiedTime);
    }

    public static class S3StorageObjectMetadataSerializer extends StdSerializer<S3StorageObjectMetadata> {
        public S3StorageObjectMetadataSerializer() {
            this(null);
        }

        public S3StorageObjectMetadataSerializer(Class<S3StorageObjectMetadata> t) {
            super(t);
        }

        public void serialize(
            S3StorageObjectMetadata value, JsonGenerator jgen, SerializerProvider provider)
            throws IOException, JsonProcessingException {
            jgen.writeStartObject();
            jgen.writeStringField("filePath", value.filePath());
            jgen.writeStringField("creationTime", value.creationTime().toString());
            jgen.writeEndObject();
        }
    }

    public static class S3ObjectStorageMetadataDeserializer extends StdDeserializer<S3StorageObjectMetadata> {
        public S3ObjectStorageMetadataDeserializer() {
            this(null);
        }

        public S3ObjectStorageMetadataDeserializer(Class<?> vc) {
            super(vc);
        }

        public S3StorageObjectMetadata deserialize(JsonParser jp, DeserializationContext ctxt)
            throws IOException, JsonProcessingException {
            JsonNode node = (JsonNode) jp.getCodec().readTree(jp);
            String filePath = node.get("filePath").asText();
            Instant creationTime =
                Instant.from(
                    DateTimeFormatter.ISO_INSTANT.parse(node.get("creationTime").asText()));
            return new S3StorageObjectMetadata(filePath, creationTime);
        }
    }
}

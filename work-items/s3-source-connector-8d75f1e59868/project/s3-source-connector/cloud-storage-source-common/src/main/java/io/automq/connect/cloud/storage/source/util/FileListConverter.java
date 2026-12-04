package io.automq.connect.cloud.storage.source.util;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.automq.connect.cloud.storage.source.StorageObjectMetadata;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class FileListConverter {
    private static Logger log = LoggerFactory.getLogger(FileListConverter.class);
    private static final ObjectMapper mapper = new ObjectMapper();

    public String convertFromMetadata(List<StorageObjectMetadata> metadata) {
        try {
            return mapper.writeValueAsString(metadata);
        } catch (JsonProcessingException e) {
            log.error(
                "Error while converting a list of {} entry to string",
                StorageObjectMetadata.class.getSimpleName(),
                e);
            throw new ConnectException((Throwable) e);
        }
    }

    public String convertFromString(String key) {
        try {
            return mapper.writeValueAsString((Object) key);
        } catch (JsonProcessingException e) {
            log.error(
                "Error while converting a list of {} entry to string",
                StorageObjectMetadata.class.getSimpleName(),
                e);
            throw new ConnectException((Throwable) e);
        }
    }

    public String convertFromStrings(List<String> keys) {
        try {
            return mapper.writeValueAsString(keys);
        } catch (JsonProcessingException e) {
            log.error(
                "Error while converting a list of {} entry to string",
                StorageObjectMetadata.class.getSimpleName(),
                e);
            throw new ConnectException((Throwable) e);
        }
    }

    public List<StorageObjectMetadata> convertToMetadata(String files) {
        try {
            return (List)
                mapper.readValue(
                    files,
                    (TypeReference) new TypeReference<List<StorageObjectMetadata>>() {
                    });
        } catch (JsonProcessingException e) {
            throw new ConnectException(
                "Error while converting from string to list of "
                    + StorageObjectMetadata.class.getSimpleName(),
                (Throwable) e);
        }
    }

    public List<String> convertToKeys(String keys) {
        try {
            return (List)
                mapper.readValue(keys, (TypeReference) new TypeReference<List<String>>() {
                });
        } catch (JsonProcessingException e) {
            throw new ConnectException(
                "Error while converting from string to list of "
                    + StorageObjectMetadata.class.getSimpleName(),
                (Throwable) e);
        }
    }
}

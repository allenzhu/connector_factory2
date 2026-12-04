package io.automq.connect.cloud.storage.source.util;

import io.automq.connect.cloud.storage.errorhandler.MalformedDataException;
import io.automq.connect.cloud.storage.errorhandler.RecordCoordinates;
import io.automq.connect.cloud.storage.source.GenericOffset;
import io.automq.connect.cloud.storage.source.StorageObject;
import io.automq.connect.cloud.storage.source.StorageObjectFormat;
import io.automq.connect.cloud.storage.source.StorageObjectMetadata;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.header.Headers;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

public class StorageObjectSourceReader {
    private static final Logger log = LoggerFactory.getLogger(StorageObjectSourceReader.class);
    private final StorageObjectFormat converter;
    private final String directoryDelimiter;
    private final String fileNameRegexPattern;
    private final StorageSourceConnectorConfig config;
    private final FileListConverter fileListConverter;

    public StorageObjectSourceReader(StorageSourceConnectorConfig config) {
        this(config, new FileListConverter());
    }

    public StorageObjectSourceReader(
        StorageSourceConnectorConfig config, FileListConverter fileListConverter)
        throws ConnectException {
        this.config = config;
        this.converter = config.getInstantiatedStorageObjectFormat();
        this.directoryDelimiter = config.getDirectoryDelimiter();
        this.fileNameRegexPattern = config.getString("filename.regex");
        this.fileListConverter = fileListConverter;
    }

    public SourceRecordOffset nextRecord(StorageObject object, String folder, long offset) {
        SourceRecordOffset nextRecord = null;
        while (nextRecord == null) {
            try {
                nextRecord =
                    this.converter.nextRecord(
                        object,
                        folder,
                        this.directoryDelimiter,
                        offset,
                        this.fileNameRegexPattern);
            } catch (Exception e) {
                long contentLength = Objects.isNull(object) ? 0L : object.getContentLength();
                this.config
                           .getErrorHandler()
                           .handle(new RecordCoordinates(folder, offset, contentLength), e);
                nextRecord = null;
                if (!(e instanceof MalformedDataException)) continue;
                return new SourceRecordOffset(null, offset, true);
            }
        }
        return nextRecord;
    }

    public SourceRecordOffset nextGenericRecord(
        StorageObject object,
        StorageObjectMetadata objectMetadata,
        long recordOffset,
        String topic,
        Integer partition,
        String sourcePartitionValue,
        GenericOffset sourceOffset,
        String devNullTopic) {
        SourceRecordOffset nextRecord = null;
        while (nextRecord == null) {
            try {
                nextRecord =
                    this.converter.nextRecord(
                        object,
                        objectMetadata,
                        recordOffset,
                        topic,
                        partition,
                        sourcePartitionValue,
                        sourceOffset,
                        this.fileListConverter,
                        devNullTopic);
            } catch (Exception e) {
                long contentLength = Objects.isNull(object) ? 0L : object.getContentLength();
                this.config
                           .getErrorHandler()
                           .handle(
                               new RecordCoordinates(
                                   objectMetadata.filePath(), recordOffset, contentLength),
                               e);
                if (!(e instanceof MalformedDataException)) continue;
                return this.maybeApplyFileMetadataHeaders(
                    MalformedDataUtil.malformedFileRecord(
                        e,
                        sourceOffset,
                        objectMetadata,
                        sourcePartitionValue,
                        recordOffset,
                        devNullTopic),
                    objectMetadata);
            }
        }
        return this.maybeApplyFileMetadataHeaders(nextRecord, objectMetadata);
    }

    SourceRecordOffset maybeApplyFileMetadataHeaders(
        SourceRecordOffset sro, StorageObjectMetadata metadata) {
        if (sro == null
            || sro.getRecord() == null
            || !this.config.fileMetadataHeadersEnabled()
            || metadata == null) {
            return sro;
        }
        SourceRecord enriched = this.enrichWithFileMetadataHeaders(sro.getRecord(), metadata);
        return new SourceRecordOffset(enriched, sro.getOffset(), sro.isEof());
    }

    private SourceRecord enrichWithFileMetadataHeaders(
        SourceRecord original, StorageObjectMetadata metadata) {
        Headers headers =
            original.headers() != null ? original.headers().duplicate() : new ConnectHeaders();
        String filePath = metadata.filePath();
        if (filePath != null) {
            String name;
            headers.addString("file.path", filePath);
            int lastDelim = filePath.lastIndexOf(this.directoryDelimiter);
            String string =
                name =
                    lastDelim < 0
                        ? filePath
                        : filePath.substring(
                        lastDelim + this.directoryDelimiter.length());
            if (!name.isEmpty()) {
                headers.addString("file.name", name);
            }
        }
        if (metadata.lastModifiedTime() != null) {
            headers.addTimestamp("file.last.modified", Date.from(metadata.lastModifiedTime()));
        }
        if (this.config.fileCreationTimeHeaderSupported() && metadata.creationTime() != null) {
            headers.addTimestamp("file.creation.time", Date.from(metadata.creationTime()));
        }
        if (metadata.size() != null) {
            headers.addLong("file.size", metadata.size().longValue());
        }
        return new SourceRecord(
            original.sourcePartition(),
            original.sourceOffset(),
            original.topic(),
            original.kafkaPartition(),
            original.keySchema(),
            original.key(),
            original.valueSchema(),
            original.value(),
            original.timestamp(),
            (Iterable) headers);
    }

    public void skip(StorageObject object, long offset) {
        this.converter.skip(object.getObjectContent(), offset);
    }

    public static Map<String, String> buildSourcePartition(String folder) {
        return Collections.singletonMap("folder", folder);
    }

    public static Map<String, String> buildSourceOffset(String filename, long offset, boolean eof) {
        HashMap<String, String> sourceOffset = new HashMap<String, String>();
        sourceOffset.put("lastFileRead", filename);
        sourceOffset.put("fileOffset", String.valueOf(offset));
        sourceOffset.put("eof", String.valueOf(eof));
        return sourceOffset;
    }
}

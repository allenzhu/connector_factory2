package io.automq.connect.cloud.storage.source;

import io.automq.connect.cloud.storage.errorhandler.MalformedDataException;
import io.automq.connect.cloud.storage.source.util.FileListConverter;
import io.automq.connect.cloud.storage.source.util.MalformedDataUtil;
import io.automq.connect.cloud.storage.source.util.Segment;
import io.automq.connect.cloud.storage.source.util.SourceRecordOffset;
import io.automq.connect.cloud.storage.source.util.StorageObjectKeyParts;
import io.automq.connect.cloud.storage.source.util.StorageObjectSourceReader;
import io.automq.connect.cloud.storage.source.util.ValueOffset;

import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedList;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.zip.GZIPInputStream;

public abstract class StorageObjectFormat {
    private static final Logger log = LoggerFactory.getLogger(StorageObjectFormat.class);
    private static final long LENGTH_ZERO = 0L;
    private static final String GZIP_EXTENSION = ".gz";
    private StorageSourceConnectorConfig config;
    private InputStream objectContent;

    public StorageObjectFormat(StorageSourceConnectorConfig config) {
        this.config = config;
    }

    public StorageObjectFormat() {
    }

    public SourceRecordOffset nextRecord(
            StorageObject storageObject,
            String folder,
            String directoryDelimiter,
            long offset,
            String fileNameRegexPattern) {
        if (this.emptyObject(storageObject)) {
            throw new MalformedDataException(
                    String.format(
                            "Invalid object %s without metadata or content length",
                            storageObject.getKey()));
        }
        Optional<StorageObjectKeyParts> maybeKeyParts =
                StorageObjectKeyParts.fromKey(
                        directoryDelimiter, storageObject.getKey(), fileNameRegexPattern);
        this.maybeUnzipObjectContent(storageObject);
        long objectSize = storageObject.getContentLength();
        ValueOffset valueOffset = this.extractRecord(this.objectContent, objectSize, offset);
        SchemaAndValue schemaAndValue = valueOffset.getRecord();
        if (maybeKeyParts.isPresent()) {
            StorageObjectKeyParts keyParts = maybeKeyParts.get();
            SourceRecord sourceRecord = null;
            if (schemaAndValue.value() != null) {
                sourceRecord =
                        new SourceRecord(
                                StorageObjectSourceReader.buildSourcePartition(folder),
                                StorageObjectSourceReader.buildSourceOffset(
                                        storageObject.getKey(),
                                        valueOffset.getOffset(),
                                        valueOffset.isEof()),
                                keyParts.getTopic(),
                                keyParts.getPartition(),
                                schemaAndValue.schema(),
                                schemaAndValue.value());
            }
            return new SourceRecordOffset(
                    sourceRecord, valueOffset.getOffset(), valueOffset.isEof());
        }
        throw new MalformedDataException(
                String.format(
                        "Storage Object key not in expected format: '%s'", storageObject.getKey()));
    }

    public SourceRecordOffset nextRecord(
            StorageObject storageObject,
            StorageObjectMetadata objectMetadata,
            long recordOffset,
            String topic,
            Integer partition,
            String sourcePartitionValue,
            GenericOffset genericOffset,
            FileListConverter fileListConverter,
            String devNullTopic) {
        if (this.emptyObject(storageObject)) {
            MalformedDataException e =
                    new MalformedDataException(
                            String.format(
                                    "Object %s doesn't exist or is invalid, without metadata or"
                                            + " content length",
                                    objectMetadata.filePath()));
            return MalformedDataUtil.malformedFileRecord(
                    e,
                    genericOffset,
                    objectMetadata,
                    sourcePartitionValue,
                    recordOffset,
                    devNullTopic);
        }
        this.maybeUnzipObjectContent(storageObject);
        long objectSize = storageObject.getContentLength();
        ValueOffset valueOffset = this.extractRecord(this.objectContent, objectSize, recordOffset);
        SchemaAndValue schemaAndValue = valueOffset.getRecord();
        boolean isCompleted = valueOffset.isEof();
        if (isCompleted) {
            genericOffset.completed().add(objectMetadata);
        }
        Map<String, String> sourceOffset =
                OffsetsUtil.buildGenericSourceOffset(
                        fileListConverter, genericOffset, recordOffset);
        SourceRecord sourceRecord = null;
        if (schemaAndValue.value() != null) {
            log.trace(
                    "Adding entry to offset topic for file {} and eof",
                    (Object) storageObject.getKey(),
                    (Object) isCompleted);
            sourceRecord =
                    new SourceRecord(
                            isCompleted
                                    ? OffsetsUtil.buildGenericSourcePartition(sourcePartitionValue)
                                    : OffsetsUtil.buildGenericSourcePartition(
                                    sourcePartitionValue + "-in_progress"),
                            sourceOffset,
                            topic,
                            partition,
                            schemaAndValue.schema(),
                            schemaAndValue.value());
        } else if (isCompleted) {
            log.trace(
                    "Pushing a null record of file {} to topic {} and its eof",
                    new Object[]{storageObject.getKey(), devNullTopic, isCompleted});
            sourceRecord =
                    new SourceRecord(
                            OffsetsUtil.buildGenericSourcePartition(sourcePartitionValue),
                            sourceOffset,
                            devNullTopic,
                            null,
                            null,
                            null);
        }
        return new SourceRecordOffset(sourceRecord, valueOffset.getOffset(), valueOffset.isEof());
    }

    protected void reset() {
        this.objectContent = null;
    }

    protected void maybeUnzipObjectContent(StorageObject storageObject) {
        if (storageObject.getKey().endsWith(GZIP_EXTENSION)) {
            try {
                if (this.objectContent != null) return;
                this.objectContent = new GZIPInputStream(this.getObjectContent(storageObject));
                return;
            } catch (IOException e) {
                throw new MalformedDataException(
                        String.format(
                                "Malformed file, unable to get input stream of file %s.",
                                storageObject.getKey()),
                        e);
            }
        } else {
            this.objectContent = this.getObjectContent(storageObject);
        }
    }

    protected InputStream getObjectContent(StorageObject storageObject) {
        return storageObject.getObjectContent();
    }

    protected Segment readUntilSeparator(
            InputStream content, String lineSeparator, long objectSize, long offset) {
        boolean eof = false;
        try {
            boolean last;
            byte[] separator = lineSeparator.getBytes(StandardCharsets.UTF_8);
            ByteArrayOutputStream stream = new ByteArrayOutputStream();
            LinkedList<Byte> pattern = new LinkedList<Byte>();
            LinkedList<Byte> lastBytes = new LinkedList<Byte>();
            for (int i = 0; i < separator.length; ++i) {
                pattern.add(separator[i]);
            }
            while (!((Object) pattern).equals(lastBytes)) {
                int bytesRead = content.read();
                if (bytesRead == -1) {
                    eof = true;
                    break;
                }
                this.fillSeparatorQueue(bytesRead, lastBytes, separator.length);
                stream.write(bytesRead);
            }
            byte[] value = null;
            if (eof) {
                last = true;
                if (stream.size() != 0) {
                    value = Arrays.copyOfRange(stream.toByteArray(), 0, stream.size());
                    log.trace(
                            "Read {} bytes from object stream and eof{}",
                            (Object) value.length,
                            (Object) eof);
                }
            } else {
                last = offset + (long) stream.size() == objectSize;
                value =
                        Arrays.copyOfRange(
                                stream.toByteArray(), 0, stream.size() - lineSeparator.length());
                log.trace(
                        "Read {} bytes from object stream and eof {}",
                        (Object) value.length,
                        (Object) last);
            }
            log.trace("Finished copying the content to byte array");
            if (last && this.objectContent != null) {
                this.objectContent.close();
                this.objectContent = null;
            }
            return new Segment(value, stream.size(), last);
        } catch (IOException e) {
            throw new ConnectException("Count not read storage object stream", (Throwable) e);
        }
    }

    public abstract ValueOffset extractRecord(InputStream var1, long var2, long var4);

    public void skip(InputStream content, long offset) {
        log.debug("Skipping object stream to offset {}", (Object) offset);
        try {
            long skipped = content.skip(offset);
            if (skipped != offset) {
                throw new ConnectException(
                        String.format(
                                "Could not skip correct number of bytes. Attempted to skip %d"
                                        + " Actually skipped %d",
                                offset, skipped));
            }
        } catch (IOException e) {
            throw new ConnectException(
                    "Could not skip to desired offset in storage object", (Throwable) e);
        }
    }

    void fillSeparatorQueue(int bytesRead, Queue<Byte> buffer, int len) {
        if (buffer.size() >= len) {
            buffer.poll();
        }
        buffer.add((byte) bytesRead);
    }

    public abstract String getExtension();

    private boolean emptyObject(StorageObject object) {
        return Objects.isNull(object)
                || Objects.isNull(object.getObjectMetadata())
                || object.getContentLength() == 0L;
    }
}

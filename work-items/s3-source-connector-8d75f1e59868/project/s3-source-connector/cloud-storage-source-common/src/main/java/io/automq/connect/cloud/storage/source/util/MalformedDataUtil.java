package io.automq.connect.cloud.storage.source.util;

import io.automq.connect.cloud.storage.source.GenericOffset;
import io.automq.connect.cloud.storage.source.OffsetsUtil;
import io.automq.connect.cloud.storage.source.StorageObjectMetadata;

import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MalformedDataUtil {
    private static Logger log = LoggerFactory.getLogger(MalformedDataUtil.class);
    private static final FileListConverter fileListConverter = new FileListConverter();

    public static SourceRecordOffset malformedFileRecord(
        Exception exception,
        GenericOffset sourceOffset,
        StorageObjectMetadata objectMetadata,
        String sourcePartitionValue,
        long recordOffset,
        String devNullTopic) {
        log.info(
            "Faced malformed exception, skipping rest of the file and sending corresponding"
                + " empty sourceRecord to topic {} from filepath {} with offset {}",
            new Object[]{devNullTopic, objectMetadata.filePath(), recordOffset});
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString(
            String.format(
                "Faced MalformedDataException while reading file %s, at offset %s",
                objectMetadata.filePath(), recordOffset),
            exception.getMessage());
        sourceOffset.completed().add(objectMetadata);
        SourceRecord sourceRecord =
            new SourceRecord(
                OffsetsUtil.buildGenericSourcePartition(sourcePartitionValue),
                OffsetsUtil.buildGenericSourceOffset(
                    fileListConverter, sourceOffset, recordOffset),
                devNullTopic,
                null,
                null,
                null,
                null,
                null,
                null,
                (Iterable) headers);
        return new SourceRecordOffset(sourceRecord, recordOffset, true);
    }
}

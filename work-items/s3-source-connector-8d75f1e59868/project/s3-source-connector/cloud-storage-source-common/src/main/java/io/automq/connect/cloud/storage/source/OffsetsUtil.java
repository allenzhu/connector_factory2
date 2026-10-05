package io.automq.connect.cloud.storage.source;

import io.automq.connect.cloud.storage.source.util.FileListConverter;

import org.apache.kafka.connect.storage.OffsetStorageReader;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class OffsetsUtil {
    public static Map<Map<String, String>, Map<String, Object>> readSourceOffsets(
        String connectorName, int maxTasks, OffsetStorageReader offsetStorageReader) {
        List<Map<String, String>> tasksOffsets =
            IntStream.range(0, maxTasks + 1000)
                     .mapToObj(
                         id ->
                             StorageSourceConnectorConfig.generateFullTaskId(
                                 connectorName, id))
                     .map(OffsetsUtil::buildGenericSourcePartition)
                     .collect(Collectors.toList());
        return offsetStorageReader.offsets(tasksOffsets).entrySet().stream()
                                  .filter(entry -> entry.getValue() != null)
                                  .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    public static Set<StorageObjectMetadata> completed(
        Map<Map<String, String>, Map<String, Object>> offsets,
        FileListConverter fileListConverter) {
        return offsets.entrySet().stream()
                      .map(taskOffset -> (String) ((Map) taskOffset.getValue()).get("completedFiles"))
                      .map(fileListConverter::convertToMetadata)
                      .flatMap(Collection::stream)
                      .collect(Collectors.toSet());
    }

    public static List<StorageObjectMetadata> completedByTask(
        Map<Map<String, String>, Map<String, Object>> offsets,
        String taskId,
        FileListConverter fileListConverter) {
        Map taskOffset =
            offsets.getOrDefault(
                OffsetsUtil.buildGenericSourcePartition(taskId), Collections.emptyMap());
        String completedFiles = (String) taskOffset.get("completedFiles");
        return completedFiles != null
            ? fileListConverter.convertToMetadata(completedFiles)
            : Collections.emptyList();
    }

    public static TreeMap<Instant, List<StorageObjectMetadata>> groupByTimestamp(
        Collection<StorageObjectMetadata> files) {
        return files.stream()
                    .collect(
                        Collectors.toMap(
                            StorageObjectMetadata::creationTime,
                            Collections::singletonList,
                            (existing, value) -> {
                                List<StorageObjectMetadata> another = existing;
                                if (another.size() == 1) {
                                    another = new ArrayList(existing);
                                }
                                another.addAll(value);
                                return another;
                            },
                            TreeMap::new));
    }

    public static Instant earliestOffset(TreeMap<Instant, List<StorageObjectMetadata>> files) {
        return files.isEmpty() ? Instant.MIN : files.firstKey();
    }

    public static Instant earliestPersistedOffset(
        Map<Map<String, String>, Map<String, Object>> offsets, String taskId) {
        Map taskOffset =
            offsets.getOrDefault(
                OffsetsUtil.buildGenericSourcePartition(taskId), Collections.emptyMap());
        String earliestPersistedTimestamp = (String) taskOffset.get("earliestIncomplete");
        return earliestPersistedTimestamp != null
            ? Instant.parse(earliestPersistedTimestamp)
            : Instant.MIN;
    }

    public static void removeCompleted(
        TreeMap<Instant, List<StorageObjectMetadata>> files,
        TreeMap<Instant, List<StorageObjectMetadata>> completed) {
        completed.forEach(
            (completedSlot, completedFiles) -> {
                List assignedFiles = (List) files.get(completedSlot);
                if (assignedFiles == null) {
                    return;
                }
                if (assignedFiles.size() == 1) {
                    if (completedFiles.contains(assignedFiles.get(0))) {
                        files.remove(completedSlot);
                    }
                } else {
                    assignedFiles.removeAll((Collection<?>) completedFiles);
                    if (assignedFiles.isEmpty()) {
                        files.remove(completedSlot);
                    }
                }
            });
    }

    public static Map<String, String> buildGenericSourcePartition(String taskId) {
        return Collections.singletonMap("taskId", taskId);
    }

    public static Map<String, String> buildGenericSourceOffset(
        FileListConverter fileListConverter, GenericOffset offset, long recordNum) {
        LinkedHashMap<String, String> sourceOffset = new LinkedHashMap<String, String>();
        sourceOffset.put("earliestIncomplete", String.valueOf(offset.timestamp()));
        sourceOffset.put(
            "completedFiles", fileListConverter.convertFromMetadata(offset.completed()));
        sourceOffset.put("recordNum", String.valueOf(recordNum));
        return sourceOffset;
    }
}

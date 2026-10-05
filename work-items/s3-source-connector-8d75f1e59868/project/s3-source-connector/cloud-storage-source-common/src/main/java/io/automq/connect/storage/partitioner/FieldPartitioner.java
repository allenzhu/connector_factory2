package io.automq.connect.storage.partitioner;

import io.automq.connect.cloud.storage.source.SourceStorage;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class FieldPartitioner implements Partitioner {
    private static final Logger log = LoggerFactory.getLogger(FieldPartitioner.class);
    private Set<String> partitions = new HashSet<String>();
    private final SourceStorage storage;
    private final StorageSourceConnectorConfig config;

    public FieldPartitioner(StorageSourceConnectorConfig config, SourceStorage storage) {
        this.storage = storage;
        this.config = config;
    }

    @Override
    public String getNextObjectName(String path, String previousObject) {
        log.trace(
            "Get next object from topic {} using previous object {} and extension {}",
            new Object[]{path, previousObject, this.config.getExtension()});
        return this.storage.getNextObjectKey(path, previousObject, this.config.getExtension());
    }

    @Override
    public Set<String> getPartitions() {
        this.partitions = this.calculatePartitions();
        return this.partitions;
    }

    @Override
    public boolean shouldReconfigure() {
        return !this.partitions.equals(this.calculatePartitions());
    }

    private Set<String> calculatePartitions() {
        ArrayList<String> topics =
            new ArrayList<String>(this.storage.listFolders(this.config.getTopicsDir(), 1));
        List<String> partitions =
            this.recursiveTraverseFolders(topics, this.config.getFieldNameList().size());
        log.debug("Got partitions {}", partitions);
        return new HashSet<String>(partitions);
    }

    private List<String> recursiveTraverseFolders(List<String> pathsSoFar, Integer depth) {
        if (0 == depth) {
            return pathsSoFar;
        }
        if (pathsSoFar.isEmpty()) {
            throw new ConnectException(
                "partition.field.name indicated more folders than were found.");
        }
        ArrayList<String> paths = new ArrayList<String>();
        for (String path : pathsSoFar) {
            paths.addAll(new ArrayList<String>(this.storage.listFolders(path, 1)));
        }
        return this.recursiveTraverseFolders(paths, depth - 1);
    }
}

package io.automq.connect.storage.partitioner;

import io.automq.connect.cloud.storage.source.SourceStorage;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

public class DefaultPartitioner implements Partitioner {
    private static final Logger log = LoggerFactory.getLogger(DefaultPartitioner.class);
    private Set<String> partitions = Collections.emptySet();
    private final SourceStorage storage;
    private final StorageSourceConnectorConfig config;

    public DefaultPartitioner(StorageSourceConnectorConfig config, SourceStorage storage) {
        this.storage = storage;
        this.config = config;
    }

    @Override
    public String getNextObjectName(String path, String previousObject) {
        log.trace(
            "Getting next object from topic {} using previous object {} and extension {}",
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
        HashSet<String> partitions =
            new HashSet<String>(this.storage.listFolders(this.config.getTopicsDir(), 2));
        log.debug("Got partitions {}", partitions);
        return partitions;
    }
}

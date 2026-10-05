package io.automq.connect.cloud.storage.source.util;

import io.automq.connect.storage.partitioner.Partitioner;

import org.apache.kafka.connect.connector.ConnectorContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;

public class PartitionCheckingTask implements Runnable {
    public static final Logger log = LoggerFactory.getLogger(PartitionCheckingTask.class);
    private final Partitioner partitioner;
    private final ConnectorContext context;
    private final AtomicBoolean isConnectorRunning;

    public PartitionCheckingTask(
        Partitioner partitioner, ConnectorContext context, AtomicBoolean isConnectorRunning) {
        this.partitioner = partitioner;
        this.context = context;
        this.isConnectorRunning = isConnectorRunning;
    }

    @Override
    public void run() {
        log.info("PartitionCheckingTask - Checking if Partitions have changed.");
        try {
            if (this.partitioner.shouldReconfigure() && this.isConnectorRunning.get()) {
                this.context.requestTaskReconfiguration();
            }
        } catch (Exception e) {
            log.error("Issue with checking for changes with Partitions", (Throwable) e);
        }
    }
}

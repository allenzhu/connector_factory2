package io.automq.connect.operations;

import io.automq.connect.utils.collect.Destination;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.source.SourceRecord;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

public class OperationContext<ConfigT extends OperationConfig> implements Destination<SourceRecord> {
    private final ConfigT config;
    private final String name;
    private final Destination<SourceRecord> recordDestination;
    private final Map<String, ?> partition;
    private final Time clock;
    private final String topicName;

    public OperationContext(
            ConfigT config,
            String name,
            String topicName,
            Map<String, ?> partition,
            Destination<SourceRecord> recordDestination,
            Time clock) {
        this.config = Objects.requireNonNull(config);
        this.name = Objects.requireNonNull(name);
        this.recordDestination = Objects.requireNonNull(recordDestination);
        this.partition = Objects.requireNonNull(partition);
        this.clock = Objects.requireNonNull(clock);
        this.topicName = Objects.requireNonNull(topicName);
    }

    public String name() {
        return this.name;
    }

    public ConfigT config() {
        return this.config;
    }

    public Time clock() {
        return this.clock;
    }

    public Map<String, ?> partition() {
        return this.partition;
    }

    public String topicName() {
        return this.topicName;
    }

    public void send(SourceRecord record) throws InterruptedException {
        this.recordDestination.send(record);
    }

    public boolean send(SourceRecord record, long timeout, TimeUnit unit)
            throws InterruptedException {
        return this.recordDestination.send(record, timeout, unit);
    }
}

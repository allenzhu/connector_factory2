package io.automq.connect.replicator.monitoring.entities;

import java.math.BigDecimal;

public final class Metric {
    public final long timestamp;
    public final BigDecimal throughput;
    public final BigDecimal messageLag;
    public final BigDecimal latency;
    public final String sourceTopic;
    public final Integer sourcePartition;
    public final String destinationTopic;

    public Metric(long timestamp, BigDecimal throughput, BigDecimal messageLag,
        BigDecimal latency, String sourceTopic, Integer sourcePartition,
        String destinationTopic) {
        this.timestamp = timestamp;
        this.throughput = throughput;
        this.messageLag = messageLag;
        this.latency = latency;
        this.sourceTopic = sourceTopic;
        this.sourcePartition = sourcePartition;
        this.destinationTopic = destinationTopic;
    }
}

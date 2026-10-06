package io.automq.connect.replicator;

import io.automq.connect.replicator.util.ByteArrayConverter;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

public class ReplicatorSourceConnectorConfig extends AbstractConfig {
    public static final String SOURCE_BOOTSTRAP_SERVERS = "src.kafka.bootstrap.servers";
    public static final String DESTINATION_BOOTSTRAP_SERVERS = "dest.kafka.bootstrap.servers";
    public static final String TOPIC_WHITELIST = "topic.whitelist";
    public static final String TOPIC_BLACKLIST = "topic.blacklist";
    public static final String TOPIC_REGEX = "topic.regex";
    public static final String TOPIC_RENAME_FORMAT = "topic.rename.format";
    public static final String TOPIC_AUTO_CREATE = "topic.auto.create";
    public static final String TOPIC_PRESERVE_PARTITIONS = "topic.preserve.partitions";
    public static final String TOPIC_POLL_INTERVAL_MS = "topic.poll.interval.ms";
    public static final String CONSUMER_POLL_TIMEOUT_MS = "consumer.poll.timeout.interval.ms";
    public static final String PROVENANCE_HEADER_ENABLE = "provenance.header.enable";
    public static final String OFFSET_START = "offset.start";
    public static final String SOURCE_KEY_CONVERTER = "src.key.converter";
    public static final String SOURCE_VALUE_CONVERTER = "src.value.converter";
    public static final String SOURCE_HEADER_CONVERTER = "src.header.converter";
    public static final String KEY_CONVERTER = "key.converter";
    public static final String VALUE_CONVERTER = "value.converter";
    public static final String HEADER_CONVERTER = "header.converter";
    public static final String TASKS_MAX = "tasks.max";

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
        .define(SOURCE_BOOTSTRAP_SERVERS, ConfigDef.Type.STRING, ConfigDef.Importance.HIGH,
            "Source Kafka bootstrap servers")
        .define(DESTINATION_BOOTSTRAP_SERVERS, ConfigDef.Type.STRING, ConfigDef.Importance.HIGH,
            "Destination Kafka bootstrap servers")
        .define(TOPIC_WHITELIST, ConfigDef.Type.LIST, "", ConfigDef.Importance.MEDIUM,
            "Topics to replicate")
        .define(TOPIC_BLACKLIST, ConfigDef.Type.LIST, "", ConfigDef.Importance.LOW,
            "Topics to exclude")
        .define(TOPIC_REGEX, ConfigDef.Type.STRING, null, ConfigDef.Importance.LOW,
            "Topic selection regular expression")
        .define(TOPIC_RENAME_FORMAT, ConfigDef.Type.STRING, "${topic}", ConfigDef.Importance.MEDIUM,
            "Destination topic format")
        .define(TOPIC_AUTO_CREATE, ConfigDef.Type.BOOLEAN, true, ConfigDef.Importance.LOW,
            "Create destination topics")
        .define(TOPIC_PRESERVE_PARTITIONS, ConfigDef.Type.BOOLEAN, true, ConfigDef.Importance.LOW,
            "Preserve source partitions")
        .define(TOPIC_POLL_INTERVAL_MS, ConfigDef.Type.INT, 30000, ConfigDef.Importance.LOW,
            "Topic metadata refresh interval")
        .define(CONSUMER_POLL_TIMEOUT_MS, ConfigDef.Type.INT, 1000, ConfigDef.Importance.LOW,
            "Consumer poll timeout")
        .define(PROVENANCE_HEADER_ENABLE, ConfigDef.Type.BOOLEAN, false, ConfigDef.Importance.LOW,
            "Add a provenance header")
        .define(OFFSET_START, ConfigDef.Type.STRING, "connect", ConfigDef.Importance.LOW,
            "Offset start policy")
        .define(SOURCE_KEY_CONVERTER, ConfigDef.Type.CLASS, ByteArrayConverter.class,
            ConfigDef.Importance.LOW, "Source key converter")
        .define(SOURCE_VALUE_CONVERTER, ConfigDef.Type.CLASS, ByteArrayConverter.class,
            ConfigDef.Importance.LOW, "Source value converter")
        .define(SOURCE_HEADER_CONVERTER, ConfigDef.Type.CLASS, ByteArrayConverter.class,
            ConfigDef.Importance.LOW, "Source header converter")
        .define(KEY_CONVERTER, ConfigDef.Type.CLASS, ByteArrayConverter.class,
            ConfigDef.Importance.LOW, "Destination key converter")
        .define(VALUE_CONVERTER, ConfigDef.Type.CLASS, ByteArrayConverter.class,
            ConfigDef.Importance.LOW, "Destination value converter")
        .define(HEADER_CONVERTER, ConfigDef.Type.CLASS, ByteArrayConverter.class,
            ConfigDef.Importance.LOW, "Destination header converter");

    public ReplicatorSourceConnectorConfig(Map<String, ?> values) {
        super(CONFIG_DEF, values);
    }

    protected ReplicatorSourceConnectorConfig(ConfigDef configDef, Map<String, ?> values) {
        super(configDef, values);
    }

    public Set<String> topics() {
        return new HashSet<>(getList(TOPIC_WHITELIST));
    }

    public Set<String> blacklist() {
        return new HashSet<>(getList(TOPIC_BLACKLIST));
    }

    public Pattern topicPattern() {
        String expression = getString(TOPIC_REGEX);
        return expression == null || expression.isBlank() ? null : Pattern.compile(expression);
    }

    public boolean selected(String topic) {
        Set<String> whitelist = topics();
        boolean included = whitelist.isEmpty() || whitelist.contains(topic);
        Pattern pattern = topicPattern();
        if (pattern != null) {
            included = included && pattern.matcher(topic).matches();
        }
        return included && !blacklist().contains(topic);
    }

    public String destinationTopic(String topic) {
        return getString(TOPIC_RENAME_FORMAT).replace("${topic}", topic);
    }

    public int taskCount() {
        Object value = originals().get(TASKS_MAX);
        if (value == null) {
            return 1;
        }
        return Math.max(1, Integer.parseInt(String.valueOf(value)));
    }

    public String sourceBootstrapServers() {
        return getString(SOURCE_BOOTSTRAP_SERVERS);
    }

    public String destinationBootstrapServers() {
        return getString(DESTINATION_BOOTSTRAP_SERVERS);
    }

    public boolean topicAutoCreate() {
        return getBoolean(TOPIC_AUTO_CREATE);
    }

    public boolean preservePartitions() {
        return getBoolean(TOPIC_PRESERVE_PARTITIONS);
    }

    public boolean provenanceEnabled() {
        return getBoolean(PROVENANCE_HEADER_ENABLE);
    }

    public int pollTimeoutMs() {
        return getInt(CONSUMER_POLL_TIMEOUT_MS);
    }

    public List<String> sourceTopics() {
        return getList(TOPIC_WHITELIST);
    }

    public String offsetReset() {
        return "consumer".equalsIgnoreCase(getString(OFFSET_START)) ? "latest" : "earliest";
    }

    public boolean useConnectOffsets() {
        return "connect".equalsIgnoreCase(getString(OFFSET_START));
    }
}

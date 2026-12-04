package io.automq.connect.cloud.storage.source.util;

import com.google.re2j.Pattern;

import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;

import org.apache.kafka.common.config.ConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

public class RegexListTopicMapper {
    private static final Logger log = LoggerFactory.getLogger(RegexListTopicMapper.class);
    private final Map<String, Pattern> mapper;

    public RegexListTopicMapper(StorageSourceConnectorConfig config) {
        LinkedHashMap<String, Pattern> mutableMapper = new LinkedHashMap<String, Pattern>();
        Collection<String> topicRegexes = config.getTopicRegexList();
        if (topicRegexes.isEmpty()) {
            throw new ConfigException(
                "topic.regex.list cannot be empty when the connector runs in "
                    + (Object) ((Object) StorageSourceConnectorConfig.Mode.GENERIC)
                    + " mode.");
        }
        log.debug("Creating regex topic mapper for " + topicRegexes + "regular expressions");
        for (String entry : topicRegexes) {
            String[] pair = entry.split(":");
            String kafkaTopic = pair[0];
            String regex = pair[1];
            log.debug(
                "Registering regex '{}' to Kafka topic '{}'",
                (Object) regex,
                (Object) kafkaTopic);
            mutableMapper.put(kafkaTopic, Pattern.compile((String) regex));
        }
        this.mapper = Collections.unmodifiableMap(mutableMapper);
    }

    public Optional<String> map(String objectPath) {
        return this.mapper.entrySet().stream()
                          .filter(e -> ((Pattern) e.getValue()).matcher((CharSequence) objectPath).matches())
                          .peek(
                              e ->
                                  log.trace(
                                      "Object path '{}' maps to Kafka topic '{}' by regex '{}'",
                                      new Object[]{objectPath, e.getKey(), e.getValue()}))
                          .findFirst()
                          .map(Map.Entry::getKey);
    }
}

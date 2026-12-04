package io.automq.connect.cloud.storage.source.util;

import com.google.re2j.Matcher;
import com.google.re2j.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

public class StorageObjectKeyParts {
    private static final Logger log = LoggerFactory.getLogger(StorageObjectKeyParts.class);
    private final String topic;
    private final Integer partition;

    private StorageObjectKeyParts(String topic, Integer partition) {
        this.topic = topic;
        this.partition = partition;
    }

    public String getTopic() {
        return this.topic;
    }

    public Integer getPartition() {
        return this.partition;
    }

    public static Optional<StorageObjectKeyParts> fromKey(
        String directoryDelimiter, String key, String fileNameRegexPattern) {
        String delim = Pattern.quote((String) directoryDelimiter);
        Pattern p = Pattern.compile((String) (".*" + delim + fileNameRegexPattern));
        Matcher m = p.matcher((CharSequence) key);
        if (m.matches()) {
            String topic = m.group(1);
            int partition = Integer.parseInt(m.group(2));
            log.trace(
                "Extracted topic {} and partition {} from key",
                (Object) topic,
                (Object) partition);
            return Optional.of(new StorageObjectKeyParts(topic, partition));
        }
        log.error("Could not extract topic and partition from key");
        return Optional.empty();
    }
}

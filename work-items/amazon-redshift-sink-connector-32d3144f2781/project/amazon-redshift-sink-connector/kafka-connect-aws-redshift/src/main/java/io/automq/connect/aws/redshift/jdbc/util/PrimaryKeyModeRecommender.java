package io.automq.connect.aws.redshift.jdbc.util;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;

import org.apache.kafka.common.config.ConfigDef.Recommender;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class PrimaryKeyModeRecommender implements Recommender {
    public static final PrimaryKeyModeRecommender INSTANCE = new PrimaryKeyModeRecommender();
    private static final List<Object> ALL_VALUES =
        Arrays.stream(JdbcSinkConfig.PrimaryKeyMode.values())
            .map(mode -> mode.name().toLowerCase())
            .collect(Collectors.toList());
    private static final List<Object> RECORD_KEY_ONLY =
        Collections.singletonList(
            JdbcSinkConfig.PrimaryKeyMode.RECORD_KEY.name().toLowerCase());

    public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
        boolean deleteEnabled = (Boolean) parsedConfig.getOrDefault("delete.enabled", false);
        return deleteEnabled ? RECORD_KEY_ONLY : ALL_VALUES;
    }

    public boolean visible(String name, Map<String, Object> parsedConfig) {
        return true;
    }
}

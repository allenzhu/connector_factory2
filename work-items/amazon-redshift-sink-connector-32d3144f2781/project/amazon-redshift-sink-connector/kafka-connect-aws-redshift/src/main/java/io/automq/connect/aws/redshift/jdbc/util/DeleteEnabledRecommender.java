package io.automq.connect.aws.redshift.jdbc.util;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;

import org.apache.kafka.common.config.ConfigDef.Recommender;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class DeleteEnabledRecommender implements Recommender {
    public static final DeleteEnabledRecommender INSTANCE = new DeleteEnabledRecommender();
    private static final List<Object> ALL_VALUES = Arrays.asList(Boolean.TRUE, Boolean.FALSE);
    private static final List<Object> DISABLED = Collections.singletonList(Boolean.FALSE);

    public List<Object> validValues(String name, Map<String, Object> parsedConfig) {
        return isRecordKeyPKMode(parsedConfig) ? ALL_VALUES : DISABLED;
    }

    public boolean visible(String name, Map<String, Object> parsedConfig) {
        return isRecordKeyPKMode(parsedConfig);
    }

    private static boolean isRecordKeyPKMode(Map<String, Object> parsedConfig) {
        return JdbcSinkConfig.PrimaryKeyMode.RECORD_KEY
            .name()
            .equalsIgnoreCase(String.valueOf(parsedConfig.get("pk.mode")));
    }
}

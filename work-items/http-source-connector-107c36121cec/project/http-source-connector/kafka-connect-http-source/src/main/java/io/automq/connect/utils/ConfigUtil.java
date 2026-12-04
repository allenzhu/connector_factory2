package io.automq.connect.utils;

import org.apache.kafka.common.config.ConfigDef;

public class ConfigUtil {
    public static int keysInGroup(ConfigDef configDef, String groupName) {
        int numKeys = 0;
        for (ConfigDef.ConfigKey key : configDef.configKeys().values()) {
            if (Strings.isNullOrBlank(groupName) && Strings.isNullOrBlank(key.group)) {
                ++numKeys;
                continue;
            }
            if (key.group == null || !key.group.equals(groupName)) continue;
            ++numKeys;
        }
        return numKeys;
    }
}

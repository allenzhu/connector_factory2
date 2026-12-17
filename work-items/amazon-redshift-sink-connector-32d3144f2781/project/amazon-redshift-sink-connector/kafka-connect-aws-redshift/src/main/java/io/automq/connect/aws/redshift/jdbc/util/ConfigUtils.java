package io.automq.connect.aws.redshift.jdbc.util;

import java.util.Map;

public class ConfigUtils {
    public static String connectorName(Map<?, ?> connectorProps) {
        Object nameValue = connectorProps.get("name");
        return nameValue != null ? nameValue.toString() : null;
    }
}

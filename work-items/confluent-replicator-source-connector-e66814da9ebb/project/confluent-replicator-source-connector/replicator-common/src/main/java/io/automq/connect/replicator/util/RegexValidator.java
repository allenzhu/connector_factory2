package io.automq.connect.replicator.util;

import java.util.regex.Pattern;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

public final class RegexValidator implements ConfigDef.Validator {
    @Override
    public void ensureValid(String name, Object value) {
        if (value != null) {
            try {
                Pattern.compile(String.valueOf(value));
            } catch (RuntimeException e) {
                throw new ConfigException(name, value, "must be a valid regular expression");
            }
        }
    }

    @Override
    public String toString() {
        return "valid regular expression";
    }
}

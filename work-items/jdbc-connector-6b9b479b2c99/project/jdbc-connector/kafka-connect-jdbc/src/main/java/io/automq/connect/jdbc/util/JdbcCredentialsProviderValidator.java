package io.automq.connect.jdbc.util;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

public class JdbcCredentialsProviderValidator implements ConfigDef.Validator {
    @Override
    public void ensureValid(String name, Object provider) {
        if (provider != null && provider instanceof Class
        && JdbcCredentialsProvider.class.isAssignableFrom((Class<?>) provider)) {
            return;
        }
        throw new ConfigException(
        name,
        provider,
        "Class must extend: " + JdbcCredentialsProvider.class
        );
    }

    @Override
    public String toString() {
        return "Any class implementing: " + JdbcCredentialsProvider.class;
    }
}


package io.automq.connect.aws.redshift.jdbc.util;

import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigException;

public class JdbcCredentialsProviderValidator implements Validator {
    public void ensureValid(String name, Object provider) {
        if (provider == null
            || !(provider instanceof Class)
            || !JdbcCredentialsProvider.class.isAssignableFrom((Class<?>) provider)) {
            throw new ConfigException(
                name, provider, "Class must extend: " + JdbcCredentialsProvider.class);
        }
    }

    @Override
    public String toString() {
        return "Any class implementing: " + JdbcCredentialsProvider.class;
    }
}

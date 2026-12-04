package io.automq.connect.utils.validators;

import org.apache.kafka.common.config.ConfigException;

import java.util.List;

class NonEmptyListValidator implements Validators.ComposeableValidator {
    public static final NonEmptyListValidator INSTANCE = new NonEmptyListValidator();

    protected NonEmptyListValidator() {}

    public void ensureValid(String name, Object value) {
        if (value == null || ((List) value).isEmpty()) {
            throw new ConfigException(name, value, "Empty list");
        }
    }

    public String toString() {
        return "Non-empty list";
    }
}

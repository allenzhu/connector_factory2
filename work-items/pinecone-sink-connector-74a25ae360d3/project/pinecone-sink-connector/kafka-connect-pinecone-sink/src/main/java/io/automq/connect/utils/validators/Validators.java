package io.automq.connect.utils.validators;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

public class Validators {
    public static ConfigDef.Validator validUri(String... schemes) {
        List<String> allowed = List.copyOf(Arrays.asList(schemes));
        return new SingleOrListValidator() {
            protected void validate(String name, Object value) {
                if (value == null) {
                    throw new ConfigException(name, null, schemeMessage());
                }
                try {
                    URI uri = new URI(value.toString());
                    if (!allowed.isEmpty() && !allowed.contains(uri.getScheme())) {
                        throw new ConfigException(name, value, schemeMessage());
                    }
                } catch (URISyntaxException e) {
                    ConfigException failure = new ConfigException(name, value, "Could not parse to URI.");
                    failure.initCause(e);
                    throw failure;
                }
            }

            private String schemeMessage() {
                return String.format("URI scheme must be one of the following. '%s'", String.join("', '", allowed));
            }

            public String toString() {
                return "URI with one of these schemes: '" + String.join("', '", allowed) + "'";
            }
        };
    }

    public static ConfigDef.Validator oneOfAnyCase(String... allowedValues) {
        Set<String> values = new LinkedHashSet<>(Arrays.asList(allowedValues));
        return new SingleOrListValidator() {
            protected void validate(String name, Object value) {
                if (value == null || values.stream().noneMatch(s -> s.equalsIgnoreCase(value.toString()))) {
                    throw new ConfigException(name, value, "Must be one of " + values);
                }
            }

            public String toString() {
                return "one of " + values;
            }
        };
    }

    public static ConfigDef.Validator between(Number minimum, Number maximum) {
        return ConfigDef.Range.between(minimum, maximum);
    }

    private abstract static class SingleOrListValidator implements ConfigDef.Validator {
        public void ensureValid(String name, Object value) {
            if (value instanceof List) {
                for (Object item : (List<?>)value) {
                    validate(name, item);
                }
            } else {
                validate(name, value);
            }
        }

        protected abstract void validate(String name, Object value);
    }
}

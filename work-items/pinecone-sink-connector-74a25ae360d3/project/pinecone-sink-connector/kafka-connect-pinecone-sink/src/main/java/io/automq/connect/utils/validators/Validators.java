package io.automq.connect.utils.validators;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

public final class Validators {
    private Validators() {}

    public static ConfigDef.Validator validUri(String... schemes) {
        return new UriValidator(schemes);
    }

    public static ConfigDef.Validator oneOfAnyCase(String... allowedValues) {
        Set<String> choices = new HashSet<>(Arrays.asList(allowedValues));
        return new SingleOrListValidator() {
            @Override
            void validate(String name, Object value) {
                if (value == null
                        || choices.stream()
                                .noneMatch(choice -> choice.equalsIgnoreCase(value.toString()))) {
                    throw new ConfigException(name, value, "Must be one of " + choices);
                }
            }

            @Override
            public String toString() {
                return "one of " + choices;
            }
        };
    }

    abstract static class SingleOrListValidator implements ConfigDef.Validator {
        @Override
        public final void ensureValid(String name, Object value) {
            if (value instanceof List<?> values) {
                for (Object element : values) {
                    validate(name, element);
                }
            } else {
                validate(name, value);
            }
        }

        abstract void validate(String name, Object value);
    }

    private static final class UriValidator extends SingleOrListValidator {
        private final List<String> schemes;

        private UriValidator(String... schemes) {
            this.schemes = Collections.unmodifiableList(Arrays.asList(schemes.clone()));
        }

        @Override
        void validate(String name, Object value) {
            if (value == null) {
                throw invalidScheme(name, value);
            }
            try {
                URI uri = new URI(value.toString());
                if (!schemes.isEmpty() && !schemes.contains(uri.getScheme())) {
                    throw invalidScheme(name, value);
                }
            } catch (URISyntaxException e) {
                ConfigException error = new ConfigException(name, value, "Could not parse to URI.");
                error.initCause(e);
                throw error;
            }
        }

        private ConfigException invalidScheme(String name, Object value) {
            String supported = String.join("', '", schemes);
            return new ConfigException(
                    name, value, "URI scheme must be one of the following. '" + supported + "'");
        }

        @Override
        public String toString() {
            return "URI with one of these schemes: '" + String.join("', '", schemes) + "'";
        }
    }
}

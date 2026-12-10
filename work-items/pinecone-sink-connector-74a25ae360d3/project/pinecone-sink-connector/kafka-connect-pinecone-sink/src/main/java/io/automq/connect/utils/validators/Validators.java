package io.automq.connect.utils.validators;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

public final class Validators {
    private Validators() {
    }

    public static ConfigDef.Validator validUri(String... schemes) {
        List<String> allowed = List.of(schemes);
        return new ConfigDef.Validator() {
            @Override
            public void ensureValid(String name, Object value) {
                if (value == null) {
                    throw new ConfigException(name, null, "URI scheme must be one of: " + allowed);
                }
                try {
                    URI uri = new URI(value.toString());
                    String scheme = uri.getScheme();
                    if (!allowed.isEmpty() && (scheme == null || !allowed.contains(scheme))) {
                        throw new ConfigException(name, value, "URI scheme must be one of: " + allowed);
                    }
                } catch (URISyntaxException error) {
                    ConfigException invalid = new ConfigException(name, value, "Could not parse to URI.");
                    invalid.initCause(error);
                    throw invalid;
                }
            }

            @Override
            public String toString() {
                return "URI with one of these schemes: " + allowed;
            }
        };
    }

    public static ConfigDef.Validator oneOfAnyCase(String... allowed) {
        return ConfigDef.CaseInsensitiveValidString.in(allowed);
    }
}

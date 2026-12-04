package io.automq.connect.cloud.storage.source;

import io.automq.connect.utils.validators.all.ConfigValidation;

import org.apache.kafka.common.config.ConfigDef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public abstract class StorageSourceConnectorValidation extends ConfigValidation {
    private static final Logger log =
        LoggerFactory.getLogger(StorageSourceConnectorValidation.class);
    private static final Set<String> INCOMPATIBLE_HEADER_CONVERTERS =
        Collections.unmodifiableSet(
            new HashSet<String>(
                Arrays.asList(
                    "org.apache.kafka.connect.converters.BooleanConverter",
                    "org.apache.kafka.connect.converters.DoubleConverter",
                    "org.apache.kafka.connect.converters.FloatConverter",
                    "org.apache.kafka.connect.converters.IntegerConverter",
                    "org.apache.kafka.connect.converters.LongConverter",
                    "org.apache.kafka.connect.converters.ShortConverter",
                    "org.apache.kafka.connect.converters.ByteArrayConverter")));

    protected StorageSourceConnectorValidation(ConfigDef configDef, Map<String, String> configs) {
        super(configDef, configs, new ConfigValidation.ConfigValidator[0]);
    }

    protected StorageSourceConnectorValidation(
        ConfigDef configDef,
        Map<String, String> configs,
        ConfigValidation.ConfigValidator... validators) {
        super(configDef, configs, validators);
    }

    protected final void performValidation() {
        if (!this.validateHeaderConverter()) {
            return;
        }
        this.performConnectorValidation();
    }

    protected abstract void performConnectorValidation();

    private boolean validateHeaderConverter() {
        Map configs = this.originals();
        if (!"true".equalsIgnoreCase((String) configs.get("file.metadata.headers.enable"))) {
            return true;
        }
        String converter = (String) configs.get("header.converter");
        if (converter != null && INCOMPATIBLE_HEADER_CONVERTERS.contains(converter)) {
            this.recordError(
                "'"
                    + converter
                    + "' cannot be used as header.converter when "
                    + "file.metadata.headers.enable"
                    + "=true due to type incompatibility.",
                "file.metadata.headers.enable");
            log.error(
                "Incompatible header.converter '{}' used with {}=true",
                (Object) converter,
                (Object) "file.metadata.headers.enable");
            return false;
        }
        return true;
    }
}

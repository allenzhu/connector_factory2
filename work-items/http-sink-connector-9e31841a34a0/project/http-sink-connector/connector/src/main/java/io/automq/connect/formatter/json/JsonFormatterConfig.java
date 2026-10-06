package io.automq.connect.formatter.json;

import io.automq.connect.formatter.api.FormatterConfig;
import io.automq.connect.utils.ConfigKeys;
import io.automq.connect.utils.validators.Validators;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.json.DecimalFormat;

import java.util.Locale;
import java.util.Map;

public class JsonFormatterConfig extends FormatterConfig {
    private static final String GROUP_NAME = "JSON Formatter";
    public static final String SCHEMA_CACHE_SIZE_CONFIG = "schemas.cache.size";
    public static final String SCHEMA_CACHE_SIZE_DISPLAY = "Cache Size";
    public static final String SCHEMA_CACHE_SIZE_DOC =
            "The maximum number of schemas that can be cached in the JSON formatter.";
    public static final int SCHEMA_CACHE_SIZE_DEFAULT = 128;
    public static final String SCHEMA_ENABLE_CONFIG = "schemas.enable";
    public static final String SCHEMA_ENABLE_DISPLAY = "Schemas Enabled";
    public static final String SCHEMA_ENABLE_DOC =
            "Include schemas within each of the serialized values and keys.";
    public static final boolean SCHEMA_ENABLE_DEFAULT = false;
    public static final String DECIMAL_FORMAT_CONFIG = "decimal.format";
    public static final String DECIMAL_FORMAT_DEFAULT = DecimalFormat.BASE64.name();
    private static final String DECIMAL_FORMAT_DOC =
            "Controls which format this converter will serialize decimals in. This value is case"
                    + " insensitive and can be either 'BASE64' (default) or 'NUMERIC'";
    private static final String DECIMAL_FORMAT_DISPLAY = "Decimal Format";
    private static final ConfigDef CONFIG_DEF = JsonFormatterConfig.configKeys().toConfigDef();
    private final int schemaCacheSize = this.getInt("schemas.cache.size");
    private final boolean enableSchemas = this.getBoolean("schemas.enable");
    private final DecimalFormat decimalFormat =
            DecimalFormat.valueOf(
                    (String) this.getString("decimal.format").toUpperCase(Locale.ROOT));

    public static ConfigDef config() {
        return CONFIG_DEF;
    }

    public static ConfigKeys configKeys() {
        ConfigKeys keys = new ConfigKeys();
        keys.define(SCHEMA_CACHE_SIZE_CONFIG, ConfigDef.Type.INT)
                .displayName(SCHEMA_CACHE_SIZE_DISPLAY)
                .defaultValue((Object) 128)
                .documentation(SCHEMA_CACHE_SIZE_DOC)
                .group(GROUP_NAME)
                .validator((ConfigDef.Validator) Validators.between((Number) 0, (Number) 2048))
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.MEDIUM);
        keys.define(SCHEMA_ENABLE_CONFIG, ConfigDef.Type.BOOLEAN)
                .displayName(SCHEMA_ENABLE_DISPLAY)
                .defaultValue((Object) false)
                .documentation(SCHEMA_ENABLE_DOC)
                .group(GROUP_NAME)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.MEDIUM);
        keys.define(DECIMAL_FORMAT_CONFIG, ConfigDef.Type.STRING)
                .displayName(DECIMAL_FORMAT_DISPLAY)
                .defaultValue((Object) DECIMAL_FORMAT_DEFAULT)
                .validator(
                        (ConfigDef.Validator)
                                ConfigDef.CaseInsensitiveValidString.in(
                                        (String[])
                                                new String[]{
                                                        DecimalFormat.BASE64.name(),
                                                        DecimalFormat.NUMERIC.name()
                                                }))
                .documentation(DECIMAL_FORMAT_DOC)
                .group(GROUP_NAME)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.MEDIUM);
        return keys;
    }

    public JsonFormatterConfig(Map<?, ?> originals) {
        super(JsonFormatterConfig.config(), originals);
    }

    public int schemaCacheSize() {
        return this.schemaCacheSize;
    }

    public boolean schemaEnable() {
        return this.enableSchemas;
    }

    public DecimalFormat decimalFormat() {
        return this.decimalFormat;
    }
}

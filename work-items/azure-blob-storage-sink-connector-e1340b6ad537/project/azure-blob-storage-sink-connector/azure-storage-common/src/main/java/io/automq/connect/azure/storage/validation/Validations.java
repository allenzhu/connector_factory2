package io.automq.connect.azure.storage.validation;

import io.automq.connect.azure.storage.CompressionType;
import io.automq.connect.azure.storage.format.bytearray.ByteArrayFormat;
import io.automq.connect.azure.storage.format.json.JsonFormat;
import io.automq.connect.utils.validators.all.ConfigValidationResult;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Validations {
    private static final Logger log = LoggerFactory.getLogger(Validations.class);

    public static void validateAll(Map<String, Object> parsedConfigs, ConfigValidationResult result) {
        validateGzipFormatCompatibility(parsedConfigs, result);
    }

    private static void validateGzipFormatCompatibility(
        Map<String, Object> parsedConfigs, ConfigValidationResult result
    ) {
        String compression = (String)parsedConfigs.get("az.compression.type");
        Object formatClassObj = parsedConfigs.get("format.class");
        String formatClassName = null;
        if (formatClassObj instanceof Class) {
            formatClassName = ((Class)formatClassObj).getName();
        }

        if (compression != null
            && formatClassName != null
            && CompressionType.GZIP.name.equalsIgnoreCase(compression)
            && !isSupportedFormatForGzip(formatClassName)) {
            log.debug("Validation failed: GZIP compression with unsupported format: {}", formatClassName);
            result.recordErrors(
                "GZIP compression is only supported with JSON and ByteArray formats. Please set az.compression.type "
                    + "to 'none' or use a supported format.",
                new String[]{"az.compression.type"}
            );
        }
    }

    private static boolean isSupportedFormatForGzip(String formatClassName) {
        boolean isJsonFormat = formatClassName.equals(JsonFormat.class.getName());
        boolean isByteArrayFormat = formatClassName.equals(ByteArrayFormat.class.getName());
        return isJsonFormat || isByteArrayFormat;
    }
}

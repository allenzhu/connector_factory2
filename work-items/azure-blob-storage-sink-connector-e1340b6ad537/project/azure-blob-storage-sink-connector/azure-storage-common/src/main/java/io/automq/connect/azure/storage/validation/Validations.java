package io.automq.connect.azure.storage.validation;

import io.automq.connect.azure.storage.CompressionType;
import io.automq.connect.azure.storage.format.bytearray.ByteArrayFormat;
import io.automq.connect.azure.storage.format.json.JsonFormat;
import io.automq.connect.utils.validators.all.ConfigValidationResult;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

public class Validations {
    private static final Logger log = LoggerFactory.getLogger(Validations.class);

    public static void validateAll(
            Map<String, Object> parsedConfigs, ConfigValidationResult result) {
        Validations.validateGzipFormatCompatibility(parsedConfigs, result);
    }

    private static void validateGzipFormatCompatibility(
            Map<String, Object> parsedConfigs, ConfigValidationResult result) {
        String compression = (String) parsedConfigs.get("az.compression.type");
        Object formatClassObj = parsedConfigs.get("format.class");
        String formatClassName = null;
        if (formatClassObj instanceof Class) {
            formatClassName = ((Class) formatClassObj).getName();
        }
        if (compression != null
                && formatClassName != null
                && CompressionType.GZIP.name.equalsIgnoreCase(compression)
                && !Validations.isSupportedFormatForGzip(formatClassName)) {
            log.debug(
                    "Validation failed: GZIP compression with unsupported format: {}",
                    (Object) formatClassName);
            result.recordErrors(
                    "GZIP compression is only supported with JSON and ByteArray formats. Please set"
                            + " az.compression.type to 'none' or use a supported format.",
                    "az.compression.type");
        }
    }

    private static boolean isSupportedFormatForGzip(String formatClassName) {
        boolean isJsonFormat =
                formatClassName.equals(JsonFormat.class.getName())
                        || formatClassName.equals(
                        "io.automq.connect.azure.blob.format.json.JsonFormat");
        boolean isByteArrayFormat =
                formatClassName.equals(ByteArrayFormat.class.getName())
                        || formatClassName.equals(
                        "io.automq.connect.azure.blob.format.bytearray.ByteArrayFormat");
        return isJsonFormat || isByteArrayFormat;
    }
}

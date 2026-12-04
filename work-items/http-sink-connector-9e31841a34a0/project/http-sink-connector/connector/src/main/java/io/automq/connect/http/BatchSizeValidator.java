package io.automq.connect.http;

import io.automq.connect.utils.validators.all.ConfigValidation;
import io.automq.connect.utils.validators.all.ConfigValidationResult;

import java.util.Map;

public class BatchSizeValidator implements ConfigValidation.ConfigValidator {
    public void ensureValid(Map<String, Object> parsedConfig, ConfigValidationResult result) {
        Boolean batchJsonAsArrayValue = (Boolean) parsedConfig.get("batch.json.as.array");
        boolean batchJsonAsArray = batchJsonAsArrayValue != null ? batchJsonAsArrayValue : true;
        int batchMaxSize = (Integer) parsedConfig.get("batch.max.size");
        if (batchMaxSize > 1) {
            if (!batchJsonAsArray) {
                String msg =
                        String.format(
                                "%s should be set to 1 when disabling %s, but value is %s",
                                "batch.max.size", "batch.json.as.array", batchMaxSize);
                result.recordError(msg, "batch.max.size");
                return;
            }
            if (TemplateUrlUtils.doesUrlContainInterestingTemplateTokens(
                    (String) parsedConfig.get("http.api.url"))) {
                result.recordError(
                        "Batch size > 1 can not be used with template URL params referring data"
                                + " from Kafka records.",
                        "batch.max.size");
                return;
            }
        }
    }
}

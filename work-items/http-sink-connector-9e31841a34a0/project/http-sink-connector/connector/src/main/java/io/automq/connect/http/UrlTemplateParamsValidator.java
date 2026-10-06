package io.automq.connect.http;

import io.automq.connect.utils.validators.all.ConfigValidation;
import io.automq.connect.utils.validators.all.ConfigValidationResult;

import java.util.Map;
import java.util.Set;

public class UrlTemplateParamsValidator implements ConfigValidation.ConfigValidator {
    public void ensureValid(Map<String, Object> parsedConfig, ConfigValidationResult result) {
        String url = (String) parsedConfig.get("http.api.url");
        Set<String> interestingTokens = TemplateUrlUtils.getInterestingTemplateTokensFromUrl(url);
        for (String token : interestingTokens) {
            long numLiterals = token.chars().filter(ch -> ch == 46).count();
            if (numLiterals < 10L) continue;
            String message =
                    String.format(
                            "Template token: %s specified in the url has more literals than the max"
                                    + " depth: %d",
                            token, 10);
            result.recordError(message, "http.api.url");
            return;
        }
    }
}

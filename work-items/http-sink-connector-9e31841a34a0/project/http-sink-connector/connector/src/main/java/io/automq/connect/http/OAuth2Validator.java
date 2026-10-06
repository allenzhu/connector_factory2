package io.automq.connect.http;

import io.automq.connect.http.config.AuthType;
import io.automq.connect.utils.validators.Validators;
import io.automq.connect.utils.validators.all.ConfigValidation;
import io.automq.connect.utils.validators.all.ConfigValidationResult;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;

import java.util.Map;

public class OAuth2Validator implements ConfigValidation.ConfigValidator {
    private static final UrlIpValidator URL_IP_VALIDATOR = new UrlIpValidator("oauth2.token.url");
    private static final HeadersValidator OAUTH_HEADERS_VALIDATOR =
            new HeadersValidator("oauth2.client.headers", "oauth2.client.header.separator");

    public void ensureValid(Map<String, Object> parsedConfig, ConfigValidationResult result) {
        String authType = (String) parsedConfig.get("auth.type");
        if (!StringUtils.equals((CharSequence) AuthType.OAUTH2.name(), (CharSequence) authType)) {
            return;
        }
        if (this.runValidator(
                parsedConfig,
                result,
                "oauth2.token.url",
                (ConfigDef.Validator)
                        Validators.validUri((String[]) new String[]{"http", "https"}))) {
            URL_IP_VALIDATOR.ensureValid(parsedConfig, result);
        }
        this.runValidator(
                parsedConfig,
                result,
                "oauth2.client.id",
                (ConfigDef.Validator) Validators.nonEmptyString());
        this.runValidator(parsedConfig, result, "oauth2.client.secret", new NonEmptyPassword());
        OAUTH_HEADERS_VALIDATOR.ensureValid(parsedConfig, result);
    }

    private boolean runValidator(
            Map<String, Object> parsedConfig,
            ConfigValidationResult result,
            String key,
            ConfigDef.Validator validator) {
        try {
            validator.ensureValid(key, parsedConfig.get(key));
            return true;
        } catch (ConfigException exception) {
            result.recordError(exception.getMessage(), key);
            return false;
        }
    }

    private static class NonEmptyPassword implements ConfigDef.Validator {
        private NonEmptyPassword() {
        }

        public void ensureValid(String name, Object o) {
            Password p = (Password) o;
            if (p == null || StringUtils.isEmpty((CharSequence) p.value())) {
                throw new ConfigException(name, o, "Password must be non-empty");
            }
        }

        public String toString() {
            return "non-empty password";
        }
    }
}

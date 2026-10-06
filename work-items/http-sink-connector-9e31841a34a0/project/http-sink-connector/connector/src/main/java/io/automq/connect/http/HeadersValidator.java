package io.automq.connect.http;

import com.google.common.util.concurrent.UncheckedExecutionException;

import io.automq.connect.utils.validators.all.ConfigValidation;
import io.automq.connect.utils.validators.all.ConfigValidationResult;

import org.apache.commons.lang3.StringUtils;
import org.apache.http.Header;
import org.apache.http.NameValuePair;
import org.apache.kafka.common.config.ConfigException;

import java.util.List;
import java.util.Map;
import java.util.Set;

public class HeadersValidator implements ConfigValidation.ConfigValidator {
    private static final Set<String> FORBIDDEN_HEADERS =
            Set.of(
                    "accept-charset",
                    "accept-encoding",
                    "access-control-request-headers",
                    "access-control-request-method",
                    "connection",
                    "content-length",
                    "cookie",
                    "cookie2",
                    "date",
                    "dnt",
                    "expect",
                    "feature-policy",
                    "host",
                    "keep-alive",
                    "origin",
                    "referer",
                    "te",
                    "trailer",
                    "trailer-encoding",
                    "upgrade",
                    "via");
    private static final Set<String> FORBIDDEN_HEADERS_PREFIXES =
            Set.of("proxy-", "sec-", "x-forwarded-");
    private final String headerConfigKey;
    private final String headerSeparatorKey;
    private final HeaderConfigParser headerConfigParser;

    public HeadersValidator(String headerConfigKey, String headerSeparatorKey) {
        this.headerConfigKey = headerConfigKey;
        this.headerSeparatorKey = headerSeparatorKey;
        this.headerConfigParser = HeaderConfigParser.getInstance();
    }

    public void ensureValid(Map<String, Object> parsedConfig, ConfigValidationResult result) {
        String headers = (String) parsedConfig.get(this.headerConfigKey);
        if (StringUtils.isEmpty((CharSequence) headers)) {
            return;
        }
        String headerSeparator = (String) parsedConfig.get(this.headerSeparatorKey);
        if (StringUtils.isEmpty((CharSequence) headerSeparator)) {
            result.recordError(
                    "The separator may not be the empty string.", this.headerSeparatorKey);
            return;
        }
        try {
            List<Header> parsedHeaders =
                    this.headerConfigParser.parseHeadersConfig(
                            this.headerConfigKey, headers, headerSeparator);
            parsedHeaders.stream()
                    .map(NameValuePair::getName)
                    .forEach(this::verifyHeaderNameAllowed);
        } catch (ConfigException ex) {
            result.recordError(ex.getMessage(), this.headerConfigKey);
        } catch (UncheckedExecutionException | IllegalArgumentException ex) {
            Throwable cause =
                    ex instanceof UncheckedExecutionException && ex.getCause() != null
                            ? ex.getCause()
                            : ex;
            result.recordError(cause.getMessage(), this.headerSeparatorKey);
        }
    }

    private void verifyHeaderNameAllowed(String headerName) throws ConfigException {
        block3:
        {
            block2:
            {
                String lowerCaseHeaderName = headerName.toLowerCase();
                if (FORBIDDEN_HEADERS.contains(lowerCaseHeaderName)) break block2;
                if (!FORBIDDEN_HEADERS_PREFIXES.stream().anyMatch(lowerCaseHeaderName::startsWith))
                    break block3;
            }
            throw new ConfigException("Header is not allowed: " + headerName);
        }
    }
}

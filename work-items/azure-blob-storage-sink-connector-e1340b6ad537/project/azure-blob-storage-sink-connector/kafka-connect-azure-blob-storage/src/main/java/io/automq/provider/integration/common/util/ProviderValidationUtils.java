package io.automq.provider.integration.common.util;

import io.automq.provider.integration.common.exception.MiddlewareCredentialsProviderException;
import io.automq.provider.integration.common.exception.UserCredentialsProviderException;

public final class ProviderValidationUtils {
    private ProviderValidationUtils() {
    }

    public static void validateRequiredField(String value, String fieldName, boolean userConfig) {
        if (!StringUtils.isBlank(value)) {
            return;
        }
        String message = String.format("%s cannot be null or empty", fieldName);
        if (userConfig) {
            throw new UserCredentialsProviderException(message);
        }
        throw new MiddlewareCredentialsProviderException(message);
    }

    public static void validateNonNegativeStrict(int value, String fieldName, boolean userConfig) {
        if (value >= 0) {
            return;
        }
        String message = String.format("%s cannot be negative", fieldName);
        if (userConfig) {
            throw new UserCredentialsProviderException(message);
        }
        throw new MiddlewareCredentialsProviderException(message);
    }

    public static long validatePositive(long value, String fieldName, long defaultValue) {
        return value > 0 ? value : defaultValue;
    }
}

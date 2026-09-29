package io.automq.provider.integration.common.exception;

public class RetryableMiddlewareException extends MiddlewareCredentialsProviderException {
    public RetryableMiddlewareException(String message) {
        super(message);
    }

    public RetryableMiddlewareException(String message, Throwable cause) {
        super(message, cause);
    }
}

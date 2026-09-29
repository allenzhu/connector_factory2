package io.automq.provider.integration.common.exception;

public class MiddlewareCredentialsProviderException extends CredentialsProviderException {
    public MiddlewareCredentialsProviderException(String message) {
        super(message);
    }

    public MiddlewareCredentialsProviderException(String message, Throwable cause) {
        super(message, cause);
    }
}

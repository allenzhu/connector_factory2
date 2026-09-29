package io.automq.provider.integration.common.exception;

public class CredentialsProviderException extends RuntimeException {
    public CredentialsProviderException(String message) {
        super(message);
    }

    public CredentialsProviderException(String message, Throwable cause) {
        super(message, cause);
    }
}

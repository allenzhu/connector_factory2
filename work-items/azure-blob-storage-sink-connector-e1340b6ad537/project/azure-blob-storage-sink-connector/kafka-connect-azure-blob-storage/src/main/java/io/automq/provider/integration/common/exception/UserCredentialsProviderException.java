package io.automq.provider.integration.common.exception;

public class UserCredentialsProviderException extends CredentialsProviderException {
    public UserCredentialsProviderException(String message) {
        super(message);
    }

    public UserCredentialsProviderException(String message, Throwable cause) {
        super(message, cause);
    }
}

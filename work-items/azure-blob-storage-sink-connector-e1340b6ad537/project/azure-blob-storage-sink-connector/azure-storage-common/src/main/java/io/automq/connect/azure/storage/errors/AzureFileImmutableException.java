package io.automq.connect.azure.storage.errors;

import org.apache.kafka.connect.errors.ConnectException;

public class AzureFileImmutableException extends ConnectException {
    public AzureFileImmutableException(String message) {
        super(message);
    }

    public AzureFileImmutableException(String s, Throwable throwable) {
        super(s, throwable);
    }
}

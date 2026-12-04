package io.automq.connect.azure.storage.errors;

import org.apache.kafka.connect.errors.RetriableException;

public class AzureFileExistsException extends RetriableException {
    public AzureFileExistsException(String message) {
        super(message);
    }
}

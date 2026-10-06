package io.automq.connect.http.exception;

import org.apache.kafka.connect.errors.ConnectException;

public class NullRecordException extends ConnectException {
    public NullRecordException(String message) {
        super(message);
    }
}

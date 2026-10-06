package io.automq.connect.http.exception;

import org.apache.kafka.connect.errors.ConnectException;

public class ReportingFailureException extends ConnectException {
    public ReportingFailureException(String s, Throwable throwable) {
        super(s, throwable);
    }
}

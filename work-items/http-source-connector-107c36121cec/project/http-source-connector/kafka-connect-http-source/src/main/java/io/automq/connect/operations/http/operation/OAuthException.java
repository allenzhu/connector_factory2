package io.automq.connect.operations.http.operation;

import org.apache.kafka.connect.errors.ConnectException;

public class OAuthException extends ConnectException {
    public OAuthException(String s) {
        super(s);
    }

    public OAuthException(Throwable throwable) {
        super(throwable);
    }

    public OAuthException(String s, Throwable throwable) {
        super(s, throwable);
    }
}

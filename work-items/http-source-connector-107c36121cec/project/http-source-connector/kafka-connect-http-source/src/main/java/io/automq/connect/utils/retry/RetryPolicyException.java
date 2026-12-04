package io.automq.connect.utils.retry;

import org.apache.kafka.connect.errors.ConnectException;

public class RetryPolicyException extends ConnectException {
    public RetryPolicyException(String msg, Exception lastException) {
        super(msg, (Throwable) lastException);
    }
}

package io.automq.connect.utils.retry;

public class RetryCountExceeded extends RetryPolicyException {
    private final int maxAttempts;

    public RetryCountExceeded(String message, int maxAttempts, Exception lastException) {
        super(message, lastException);
        this.maxAttempts = maxAttempts;
    }

    public int attempts() {
        return maxAttempts;
    }
}

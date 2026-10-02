package io.automq.connect.storage.errors;

import org.apache.kafka.connect.errors.ConnectException;

public class PartitionException extends ConnectException {

    private static final long serialVersionUID = 1L;

    public PartitionException(String s) {
        super(s);
    }

    public PartitionException(String s, Throwable throwable) {
        super(s, throwable);
    }

    public PartitionException(Throwable throwable) {
        super(throwable);
    }
}

package io.automq.connect.aws.redshift.jdbc.sink;

import org.apache.kafka.connect.errors.ConnectException;

public class TableAlterOrCreateException extends ConnectException {
    public TableAlterOrCreateException(String reason) {
        super(reason);
    }

    public TableAlterOrCreateException(String reason, Throwable throwable) {
        super(reason, throwable);
    }
}

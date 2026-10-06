package io.automq.connect.utils.schema;

import org.apache.kafka.connect.errors.ConnectException;

public class InvalidFieldPathException extends ConnectException {
    public InvalidFieldPathException(String s) {
        super(s);
    }

    public InvalidFieldPathException(String s, Throwable throwable) {
        super(s, throwable);
    }

    public InvalidFieldPathException(Throwable throwable) {
        super(throwable);
    }
}

package io.automq.connect.parquet.format.exception;

import java.io.IOException;

public class UnSupportedStreamTypeException extends IOException {
    public UnSupportedStreamTypeException(String cause) {
        super(cause);
    }
}

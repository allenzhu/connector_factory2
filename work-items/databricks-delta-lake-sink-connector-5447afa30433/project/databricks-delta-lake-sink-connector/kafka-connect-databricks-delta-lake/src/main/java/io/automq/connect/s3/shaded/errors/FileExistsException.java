package io.automq.connect.s3.shaded.errors;

import org.apache.kafka.connect.errors.RetriableException;

public class FileExistsException extends RetriableException {
    public FileExistsException(String s) {
        super(s);
    }
}

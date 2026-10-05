package io.automq.connect.cloud.storage.errorhandler.handlers;

import io.automq.connect.cloud.storage.errorhandler.RecordCoordinates;

import org.apache.kafka.connect.errors.ConnectException;

public class ReThrowErrorHandler implements ErrorHandler {
    @Override
    public void handle(RecordCoordinates coordinates, Exception e) {
        throw new ConnectException(
            "Error while executing read with record co-ordinates : " + coordinates.toString(),
            (Throwable) e);
    }
}

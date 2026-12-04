package io.automq.connect.cloud.storage.errorhandler.handlers;

import io.automq.connect.cloud.storage.errorhandler.RecordCoordinates;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class IgnoreErrorHandler implements ErrorHandler {
    private static final Logger log = LoggerFactory.getLogger(IgnoreErrorHandler.class);

    @Override
    public void handle(RecordCoordinates coordinates, Exception e) {
        log.debug(
            "Error while executing read with record co-ordinates : " + coordinates.toString(),
            (Throwable) e);
    }
}

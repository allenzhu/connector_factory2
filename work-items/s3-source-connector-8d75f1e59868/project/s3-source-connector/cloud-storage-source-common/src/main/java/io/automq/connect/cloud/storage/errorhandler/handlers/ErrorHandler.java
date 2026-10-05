package io.automq.connect.cloud.storage.errorhandler.handlers;

import io.automq.connect.cloud.storage.errorhandler.RecordCoordinates;

@FunctionalInterface
public interface ErrorHandler {
    public void handle(RecordCoordinates var1, Exception var2);
}

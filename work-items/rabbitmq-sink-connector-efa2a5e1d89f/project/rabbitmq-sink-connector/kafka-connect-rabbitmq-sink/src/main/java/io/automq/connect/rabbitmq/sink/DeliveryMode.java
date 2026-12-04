package io.automq.connect.rabbitmq.sink;

public enum DeliveryMode {
    TRANSIENT(1),
    PERSISTENT(2);

    private final int mode;

    DeliveryMode(int mode) {
        this.mode = mode;
    }

    public int getMode() {
        return mode;
    }
}

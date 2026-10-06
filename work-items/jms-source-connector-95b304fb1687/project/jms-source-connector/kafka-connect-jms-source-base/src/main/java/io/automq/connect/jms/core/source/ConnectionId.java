package io.automq.connect.jms.core.source;

import java.util.concurrent.atomic.AtomicInteger;

public class ConnectionId {
    protected final int id;
    protected final String str;

    public static Generator createGenerator() {
        AtomicInteger counter = new AtomicInteger(1);
        return () -> new ConnectionId(counter.getAndIncrement());
    }

    protected ConnectionId(int id) {
        this.id = id;
        this.str = String.format("connection %d", id);
    }

    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || this.getClass() != o.getClass()) {
            return false;
        }
        ConnectionId that = (ConnectionId) o;
        return this.id == that.id;
    }

    public int hashCode() {
        return this.id;
    }

    public String toString() {
        return this.str;
    }

    @FunctionalInterface
    public static interface Generator {
        public ConnectionId next();
    }
}

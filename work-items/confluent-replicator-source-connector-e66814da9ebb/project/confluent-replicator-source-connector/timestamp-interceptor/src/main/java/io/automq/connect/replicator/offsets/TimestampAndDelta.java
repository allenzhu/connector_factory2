package io.automq.connect.replicator.offsets;

public final class TimestampAndDelta {
    private final long timestamp;
    private final short delta;

    public TimestampAndDelta(long timestamp) {
        this(timestamp, (short) 0);
    }

    public TimestampAndDelta(long timestamp, short delta) {
        this.timestamp = timestamp;
        this.delta = delta;
    }

    public long timestamp() {
        return timestamp;
    }

    public short delta() {
        return delta;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof TimestampAndDelta value)) {
            return false;
        }
        return timestamp == value.timestamp && delta == value.delta;
    }

    @Override
    public int hashCode() {
        return 31 * Long.hashCode(timestamp) + Short.hashCode(delta);
    }

    @Override
    public String toString() {
        return "TimestampAndDelta{" + timestamp + "," + delta + "}";
    }
}

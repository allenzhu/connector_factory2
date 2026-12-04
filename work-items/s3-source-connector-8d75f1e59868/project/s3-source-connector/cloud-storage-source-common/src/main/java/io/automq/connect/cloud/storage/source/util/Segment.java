package io.automq.connect.cloud.storage.source.util;

public class Segment {
    private final byte[] value;
    private final int length;
    private final boolean last;

    public Segment(byte[] value, int length, boolean last) {
        this.value = value;
        this.length = length;
        this.last = last;
    }

    public byte[] getValue() {
        return this.value;
    }

    public int getLength() {
        return this.length;
    }

    public boolean isLast() {
        return this.last;
    }
}

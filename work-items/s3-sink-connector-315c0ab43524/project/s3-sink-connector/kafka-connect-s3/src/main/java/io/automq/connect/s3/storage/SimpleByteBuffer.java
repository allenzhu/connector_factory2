package io.automq.connect.s3.storage;

import java.nio.ByteBuffer;

/** A simple byte buf */
public class SimpleByteBuffer implements ByteBuf {

    private ByteBuffer buffer;

    public SimpleByteBuffer(int capacity) {
        this.buffer = ByteBuffer.allocate(capacity);
    }

    public void put(byte b) {
        this.buffer.put(b);
    }

    public void put(byte[] src, int offset, int length) {
        this.buffer.put(src, offset, length);
    }

    public boolean hasRemaining() {
        return this.buffer.hasRemaining();
    }

    public int remaining() {
        return this.buffer.remaining();
    }

    public int position() {
        return this.buffer.position();
    }

    public void clear() {
        this.buffer.clear();
    }

    public byte[] array() {
        return this.buffer.array();
    }
}

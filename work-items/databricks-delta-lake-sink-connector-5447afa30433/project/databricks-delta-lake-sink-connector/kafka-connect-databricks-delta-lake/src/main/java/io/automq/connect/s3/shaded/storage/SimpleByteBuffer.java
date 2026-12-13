package io.automq.connect.s3.shaded.storage;

import java.nio.ByteBuffer;

public class SimpleByteBuffer implements ByteBuf {
    private ByteBuffer buffer;

    public SimpleByteBuffer(int capacity) {
        this.buffer = ByteBuffer.allocate(capacity);
    }

    @Override
    public void put(byte b) {
        this.buffer.put(b);
    }

    @Override
    public void put(byte[] src, int offset, int length) {
        this.buffer.put(src, offset, length);
    }

    @Override
    public boolean hasRemaining() {
        return this.buffer.hasRemaining();
    }

    @Override
    public int remaining() {
        return this.buffer.remaining();
    }

    @Override
    public int position() {
        return this.buffer.position();
    }

    @Override
    public void clear() {
        this.buffer.clear();
    }

    @Override
    public byte[] array() {
        return this.buffer.array();
    }
}

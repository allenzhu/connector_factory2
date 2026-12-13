package io.automq.connect.s3.shaded.storage;

public interface ByteBuf {
    public void put(byte value);

    public void put(byte[] bytes, int offset, int length);

    public boolean hasRemaining();

    public int remaining();

    public int position();

    public void clear();

    public byte[] array();
}

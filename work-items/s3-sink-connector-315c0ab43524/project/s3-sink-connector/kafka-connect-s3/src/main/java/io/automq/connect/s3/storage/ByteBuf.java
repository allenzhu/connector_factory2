package io.automq.connect.s3.storage;

/** A interface for S3OutputStream to write s3-part. */
public interface ByteBuf {

    void put(byte b);

    void put(byte[] src, int offset, int length);

    boolean hasRemaining();

    int remaining();

    int position();

    void clear();

    byte[] array();
}

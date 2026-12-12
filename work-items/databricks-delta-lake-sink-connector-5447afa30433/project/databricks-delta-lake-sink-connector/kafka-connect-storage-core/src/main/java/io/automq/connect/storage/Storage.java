package io.automq.connect.storage;

import org.apache.avro.file.SeekableInput;

import java.io.Closeable;
import java.io.OutputStream;

public interface Storage<C, R> extends Closeable {
    public boolean exists(String var1);

    public boolean create(String var1);

    public OutputStream create(String var1, C var2, boolean var3);

    public SeekableInput open(String var1, C var2);

    public OutputStream append(String var1);

    public void delete(String var1);

    public R list(String var1);

    @Override
    public void close();

    public String url();

    public C conf();
}

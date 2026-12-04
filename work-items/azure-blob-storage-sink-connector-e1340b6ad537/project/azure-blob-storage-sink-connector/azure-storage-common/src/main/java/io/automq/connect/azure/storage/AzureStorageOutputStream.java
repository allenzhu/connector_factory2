package io.automq.connect.azure.storage;

import org.apache.parquet.io.PositionOutputStream;

import java.io.IOException;
import java.io.OutputStream;

public abstract class AzureStorageOutputStream extends PositionOutputStream {
    public OutputStream wrapForCompression() {
        return this;
    }

    public void commit() throws IOException {
    }

    @Override
    public void write(int b) throws IOException {
    }

    @Override
    public long getPos() throws IOException {
        return 0L;
    }

    public abstract void setCommit() throws IOException;
}

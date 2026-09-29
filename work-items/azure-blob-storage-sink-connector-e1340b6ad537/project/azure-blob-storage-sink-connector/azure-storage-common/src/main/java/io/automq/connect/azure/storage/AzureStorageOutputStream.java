package io.automq.connect.azure.storage;

import java.io.IOException;
import java.io.OutputStream;
import org.apache.parquet.io.PositionOutputStream;

public abstract class AzureStorageOutputStream extends PositionOutputStream {
    public OutputStream wrapForCompression() {
        return this;
    }

    public void commit() throws IOException {
    }

    public void write(int b) throws IOException {
    }

    public long getPos() throws IOException {
        return 0L;
    }

    public abstract void setCommit() throws IOException;
}

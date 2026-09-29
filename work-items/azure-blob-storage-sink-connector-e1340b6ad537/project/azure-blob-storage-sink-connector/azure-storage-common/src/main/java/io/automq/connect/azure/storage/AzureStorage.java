package io.automq.connect.azure.storage;

import io.confluent.connect.storage.Storage;
import java.io.IOException;
import java.io.OutputStream;
import org.apache.avro.file.SeekableInput;

public abstract class AzureStorage<C extends AzureStorageSinkConnectorConfig, T> implements Storage<C, Iterable<T>> {
    protected final C conf;

    public AzureStorage(C conf) {
        this.conf = conf;
    }

    public void commit(OutputStream azureStorageOutputStream) throws IOException {
        if (azureStorageOutputStream instanceof AzureStorageOutputStream) {
            ((AzureStorageOutputStream)azureStorageOutputStream).commit();
        } else {
            throw new UnsupportedOperationException("This should be an Azure Storage OutputStream.");
        }
    }

    public abstract AzureStorageOutputStream create(String var1, boolean var2);

    public boolean create(String name) {
        throw new UnsupportedOperationException("This will not be supported in an Azure Storage Connector");
    }

    public AzureStorageOutputStream create(String path, C conf, boolean overwrite) {
        return this.create(path, overwrite);
    }

    public OutputStream append(String filename) {
        throw new UnsupportedOperationException("This is not currently supported in an Azure Storage Connector");
    }

    public void delete(String name) {
        throw new UnsupportedOperationException("This is not currently supported in an Azure Storage Connector");
    }

    public void close() {
    }

    public C conf() {
        return this.conf;
    }

    public Iterable<T> list(String path) {
        throw new UnsupportedOperationException("This is not currently supported in an Azure Storage Connector");
    }

    public SeekableInput open(String path, C conf) {
        throw new UnsupportedOperationException("This is not currently supported in an Azure Storage Connector");
    }
}

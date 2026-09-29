package io.automq.connect.azure.storage;

import io.confluent.connect.storage.Storage;

import org.apache.avro.file.SeekableInput;

import java.io.IOException;
import java.io.OutputStream;

public abstract class AzureStorage<C extends AzureStorageSinkConnectorConfig, T> implements Storage<C, Iterable<T>> {
    protected final C conf;

    public AzureStorage(C conf) {
        this.conf = conf;
    }

    public void commit(OutputStream azureStorageOutputStream) throws IOException {
        if (!(azureStorageOutputStream instanceof AzureStorageOutputStream)) {
            throw new UnsupportedOperationException(
                    "This should be an Azure Storage OutputStream.");
        }
        ((AzureStorageOutputStream) azureStorageOutputStream).commit();
    }

    public abstract AzureStorageOutputStream create(String var1, boolean var2);

    @Override
    public boolean create(String name) {
        throw new UnsupportedOperationException(
                "This will not be supported in an Azure Storage Connector");
    }

    @Override
    public AzureStorageOutputStream create(String path, C conf, boolean overwrite) {
        return this.create(path, overwrite);
    }

    @Override
    public OutputStream append(String filename) {
        throw new UnsupportedOperationException(
                "This is not currently supported in an Azure Storage Connector");
    }

    @Override
    public void delete(String name) {
        throw new UnsupportedOperationException(
                "This is not currently supported in an Azure Storage Connector");
    }

    @Override
    public void close() {
    }

    @Override
    public C conf() {
        return this.conf;
    }

    @Override
    public Iterable<T> list(String path) {
        throw new UnsupportedOperationException(
                "This is not currently supported in an Azure Storage Connector");
    }

    @Override
    public SeekableInput open(String path, C conf) {
        throw new UnsupportedOperationException(
                "This is not currently supported in an Azure Storage Connector");
    }
}

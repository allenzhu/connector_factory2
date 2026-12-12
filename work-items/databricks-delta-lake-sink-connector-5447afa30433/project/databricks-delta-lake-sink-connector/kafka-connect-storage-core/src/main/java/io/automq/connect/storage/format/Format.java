package io.automq.connect.storage.format;

public interface Format<C, T> {
    public RecordWriterProvider<C> getRecordWriterProvider();

    public SchemaFileReader<C, T> getSchemaFileReader();

    @Deprecated
    public Object getHiveFactory();
}

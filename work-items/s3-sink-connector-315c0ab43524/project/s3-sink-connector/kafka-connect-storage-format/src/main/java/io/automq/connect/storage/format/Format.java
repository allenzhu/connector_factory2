package io.automq.connect.storage.format;

/**
 * Storage format.
 *
 * @param <C> Storage configuration type.
 * @param <T> Type used to discover objects in storage (e.g. Path in HDFS, String in S3).
 */
public interface Format<C, T> {
    RecordWriterProvider<C> getRecordWriterProvider();

    SchemaFileReader<C, T> getSchemaFileReader();

    @Deprecated
    Object getHiveFactory();
}

package io.automq.connect.storage.format;

/**
 * Provider of a record writer for this storage.
 *
 * @param <C> Storage configuration type.
 */
public interface RecordWriterProvider<C> {
    String getExtension();

    RecordWriter getRecordWriter(C conf, String fileName);
}

package io.automq.connect.storage.format;

public interface RecordWriterProvider<C> {
    public String getExtension();

    public RecordWriter getRecordWriter(C var1, String var2);
}

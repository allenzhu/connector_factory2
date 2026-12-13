package io.automq.connect.storage.format;

import org.apache.kafka.connect.data.Schema;

import java.io.Closeable;
import java.util.Iterator;

public interface SchemaFileReader<C, T> extends Iterator<Object>, Iterable<Object>, Closeable {
    public Schema getSchema(C var1, T var2);
}

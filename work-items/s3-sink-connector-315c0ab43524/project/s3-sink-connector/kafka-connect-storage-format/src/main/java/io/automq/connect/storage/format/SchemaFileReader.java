package io.automq.connect.storage.format;

import org.apache.kafka.connect.data.Schema;

import java.io.Closeable;
import java.util.Iterator;

/**
 * Interface for reading a schema from the storage.
 *
 * @param <C> Storage configuration type.
 * @param <T> Type used to discover objects in storage (e.g. Path in HDFS, String in S3).
 */
public interface SchemaFileReader<C, T> extends Iterator<Object>, Iterable<Object>, Closeable {
    /**
     * Get the schema for this object at the given path.
     *
     * @param conf storage configuration.
     * @param path the path to the object.
     * @return the schema.
     */
    Schema getSchema(C conf, T path);
}

package io.automq.connect.storage.common;

import java.util.List;

public interface SchemaGenerator<T> {
    public List<T> newPartitionFields(String var1);
}

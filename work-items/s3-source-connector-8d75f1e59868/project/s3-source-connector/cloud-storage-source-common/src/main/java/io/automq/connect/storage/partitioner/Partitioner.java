package io.automq.connect.storage.partitioner;

import java.util.Set;

public interface Partitioner {
    public Set<String> getPartitions();

    public String getNextObjectName(String var1, String var2);

    public boolean shouldReconfigure();
}

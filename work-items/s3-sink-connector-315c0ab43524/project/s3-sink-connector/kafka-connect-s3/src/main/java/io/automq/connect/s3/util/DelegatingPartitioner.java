package io.automq.connect.s3.util;

import io.automq.connect.storage.partitioner.Partitioner;

/**
 * Abstract base class for partitioners that wrap/delegate to another partitioner.
 *
 * <p>Subclasses are responsible for implementing all Partitioner methods and typically delegate
 * these calls to the wrapped partitioner.
 *
 * @param <T> the type of partition fields
 */
public abstract class DelegatingPartitioner<T> implements Partitioner<T> {

    protected final Partitioner<T> delegatePartitioner;

    /**
     * Constructs a delegating partitioner that wraps another partitioner.
     *
     * @param delegatePartitioner the partitioner to wrap
     */
    public DelegatingPartitioner(Partitioner<T> delegatePartitioner) {
        this.delegatePartitioner = delegatePartitioner;
    }

    /**
     * Returns the delegate partitioner that this partitioner wraps.
     *
     * @return the delegate partitioner
     */
    public Partitioner<T> getDelegatePartitioner() {
        return delegatePartitioner;
    }
}

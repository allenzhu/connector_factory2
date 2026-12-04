package io.automq.connect.storage;

import org.apache.kafka.connect.errors.ConnectException;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;

/** A factory of storage instances. */
public class StorageFactory {

    /**
     * Instantiate a specific storage type, given a configuration and its class along with the
     * storage address.
     *
     * @param storageClass the class of the storage.
     * @param confClass the class of the configuration.
     * @param conf the configuration contents.
     * @param url the address of the storage.
     * @param <S> the storage type.
     * @param <C> the configuration type.
     * @return the storage instance upon success.
     * @throws ConnectException on error.
     */
    public static <S extends Storage<C, ?>, C> S createStorage(
            Class<S> storageClass, Class<C> confClass, C conf, String url) {
        try {
            Constructor<S> constructor = storageClass.getConstructor(confClass, String.class);
            return constructor.newInstance(conf, url);
        } catch (NoSuchMethodException
                | InvocationTargetException
                | InstantiationException
                | IllegalAccessException e) {
            throw new ConnectException(e);
        }
    }
}

package io.automq.connect.storage;

import org.apache.kafka.connect.errors.ConnectException;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;

public class StorageFactory {
    public static <S extends Storage<C, ?>, C> S createStorage(
            Class<S> storageClass, Class<C> confClass, C conf, String url) {
        try {
            Constructor<S> constructor = storageClass.getConstructor(confClass, String.class);
            return (S) ((Storage) constructor.newInstance(conf, url));
        } catch (IllegalAccessException
                | InstantiationException
                | NoSuchMethodException
                | InvocationTargetException e) {
            throw new ConnectException(e);
        }
    }
}

package io.automq.connect.utils.collect;

import java.util.concurrent.TimeUnit;

public interface Destination<T> {
    public void send(T var1) throws InterruptedException;

    public boolean send(T var1, long var2, TimeUnit var4) throws InterruptedException;
}

package io.automq.common.utils;

public interface Time {
    public long milliseconds();

    public long nanoseconds();

    public void sleep(long var1);
}

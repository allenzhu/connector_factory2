package io.automq.common.utils;

public interface Time {
    long milliseconds();

    long nanoseconds();

    void sleep(long milliseconds);
}

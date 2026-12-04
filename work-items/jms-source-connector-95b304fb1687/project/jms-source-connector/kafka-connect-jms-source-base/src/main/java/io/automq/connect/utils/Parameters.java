package io.automq.connect.utils;

public class Parameters {
    public static void assertPositive(int value, String description) {
        if (value < 1) {
            throw new IllegalArgumentException(
                    String.format("%s was %d but must be positive", description, value));
        }
    }
}

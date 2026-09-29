package io.automq.connect.ak.util;

import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.Objects;
import java.util.stream.Stream;

public class Utils {
    public static <T> String join(T[] values, String separator) {
        return join(Arrays.asList(values), separator);
    }

    public static <T> String join(Collection<T> values, String separator) {
        Objects.requireNonNull(values);
        return mkString(values.stream(), "", "", separator);
    }

    public static <T> String mkString(
            Stream<T> values, String begin, String end, String separator) {
        Objects.requireNonNull(values);
        StringBuilder result = new StringBuilder(begin);
        Iterator<T> iterator = values.iterator();
        while (iterator.hasNext()) {
            result.append(iterator.next());
            if (iterator.hasNext()) {
                result.append(separator);
            }
        }
        return result.append(end).toString();
    }
}

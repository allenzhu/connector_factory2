package io.automq.connect.utils.collect;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

public final class ImmutableList {
    private ImmutableList() {
    }

    public static <T> List<T> copyOf(Iterable<? extends T> values) {
        List<T> result = new ArrayList<>();
        values.forEach(result::add);
        return Collections.unmodifiableList(result);
    }

    public static <T> List<T> copyOf(Iterator<? extends T> values) {
        List<T> result = new ArrayList<>();
        values.forEachRemaining(result::add);
        return Collections.unmodifiableList(result);
    }

    public static <T> List<T> copyOf(Collection<? extends T> values) {
        return Collections.unmodifiableList(new ArrayList<>(values));
    }

    @SafeVarargs
    public static <T> List<T> copyOf(T... values) {
        return of(values);
    }

    @SafeVarargs
    public static <T> List<T> of(T... values) {
        List<T> result = new ArrayList<>();
        Collections.addAll(result, values);
        return Collections.unmodifiableList(result);
    }
}

package io.automq.connect.formatter.api;

import java.util.Map;

public interface FormatterProvider {
    String name();

    Class<? extends Formatter> formatterClass();

    Formatter create(Map<String, ?> properties);
}

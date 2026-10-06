package io.automq.connect.formatter.api;

public class FormatterProviderNotFoundException extends RuntimeException {
    public FormatterProviderNotFoundException(String s) {
        super(s);
    }

    public FormatterProviderNotFoundException(String s, Throwable throwable) {
        super(s, throwable);
    }

    public FormatterProviderNotFoundException(Throwable throwable) {
        super(throwable);
    }
}

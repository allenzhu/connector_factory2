package io.automq.connect.aws.redshift.jdbc.util;

public enum QuoteMethod {
    ALWAYS("always"),
    NEVER("never");

    private final String name;

    public static QuoteMethod get(String name) {
        for (QuoteMethod method : values()) {
            if (method.toString().equalsIgnoreCase(name)) {
                return method;
            }
        }

        throw new IllegalArgumentException("No matching QuoteMethod found for '" + name + "'");
    }

    private QuoteMethod(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return this.name;
    }
}

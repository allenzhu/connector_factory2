package io.automq.connect.aws.redshift.jdbc.util;

public enum DateCalendarSystem {
    LEGACY,
    PROLEPTIC_GREGORIAN;

    public static DateCalendarSystem fromConfigValue(String configValue) {
        if (configValue == null) {
            return LEGACY;
        } else {
            String normalized = configValue.trim();

            for (DateCalendarSystem system : values()) {
                if (system.toString().equals(normalized)) {
                    return system;
                }
            }

            throw new IllegalArgumentException(
                "Invalid date calendar system: '"
                    + configValue
                    + "'. Valid values are: 'LEGACY', 'PROLEPTIC_GREGORIAN'");
        }
    }

    public boolean isModern() {
        return this == PROLEPTIC_GREGORIAN;
    }

    public static String[] getValidConfigValues() {
        return new String[]{LEGACY.toString(), PROLEPTIC_GREGORIAN.toString()};
    }
}

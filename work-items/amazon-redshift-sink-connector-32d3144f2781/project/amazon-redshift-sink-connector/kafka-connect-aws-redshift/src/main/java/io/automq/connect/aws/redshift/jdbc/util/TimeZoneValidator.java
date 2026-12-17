package io.automq.connect.aws.redshift.jdbc.util;

import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.ZoneId;

public class TimeZoneValidator implements Validator {
    public static final TimeZoneValidator INSTANCE = new TimeZoneValidator();
    private static final Logger log = LoggerFactory.getLogger(TimeZoneValidator.class);

    public void ensureValid(String name, Object value) {
        if (value != null && !ZoneId.getAvailableZoneIds().contains(value.toString())) {
            try {
                ZoneId.of(value.toString(), ZoneId.SHORT_IDS);
                log.info("Falling back to short IDs for timezone: {}", value);
            } catch (Exception ignored) {
                throw new ConfigException(
                    name,
                    value,
                    "Invalid time zone. See the list of valid time zones at"
                        + " https://docs.oracle.com/javase/8/docs/api/java/time/ZoneId.html#shortIds");
            }
        }
    }

    @Override
    public String toString() {
        return "Any valid JDK time zone";
    }
}

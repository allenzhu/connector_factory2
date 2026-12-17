package io.automq.connect.aws.redshift.jdbc.util;

import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.chrono.ChronoZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;

public class DateTimeUtils {
    static final long MILLISECONDS_PER_SECOND = TimeUnit.SECONDS.toMillis(1L);
    static final long MICROSECONDS_PER_MILLISECOND = TimeUnit.MILLISECONDS.toMicros(1L);
    static final long MICROSECONDS_PER_SECOND = TimeUnit.SECONDS.toMicros(1L);
    static final long NANOSECONDS_PER_MILLISECOND = TimeUnit.MILLISECONDS.toNanos(1L);
    static final long NANOSECONDS_PER_SECOND = TimeUnit.SECONDS.toNanos(1L);
    static final long NANOSECONDS_PER_MICROSECOND = TimeUnit.MICROSECONDS.toNanos(1L);
    static final DateTimeFormatter ISO_DATE_TIME_MICROS_FORMAT =
        DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");
    static final DateTimeFormatter ISO_DATE_TIME_NANOS_FORMAT =
        DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS");
    private static final ThreadLocal<Map<TimeZone, Calendar>> TIMEZONE_CALENDARS =
        ThreadLocal.withInitial(HashMap::new);
    private static final DateTimeFormatter DATE_FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter TIME_FORMATTER =
        DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static final DateTimeFormatter TIMESTAMP_FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    public static Calendar getZoneIdCalendar(ZoneId zoneId) {
        TimeZone timeZone = TimeZone.getTimeZone(zoneId);
        return TIMEZONE_CALENDARS.get().computeIfAbsent(timeZone, GregorianCalendar::new);
    }

    public static String formatDate(Date date, ZoneId zoneId) {
        ZonedDateTime zoned = date.toInstant().atZone(zoneId);
        return DATE_FORMATTER.format(zoned);
    }

    public static String formatTime(Date date, ZoneId zoneId) {
        ZonedDateTime zoned = date.toInstant().atZone(zoneId);
        return TIME_FORMATTER.format(zoned);
    }

    public static String formatTimestamp(Date date, ZoneId zoneId) {
        ZonedDateTime zoned = date.toInstant().atZone(zoneId);
        return TIMESTAMP_FORMATTER.format(zoned);
    }

    public static Timestamp formatSinkMicrosTimestamp(Long epochMicros) {
        return Optional.ofNullable(epochMicros)
            .map(
                micros -> {
                    long epochSeconds = micros / MICROSECONDS_PER_SECOND;
                    int nanos =
                        (int)
                            (micros
                                % MICROSECONDS_PER_SECOND
                                                    * NANOSECONDS_PER_MICROSECOND);
                    return Timestamp.from(Instant.ofEpochSecond(epochSeconds, nanos));
                    })
            .orElse(null);
    }

    public static Timestamp formatSinkMicrosTimestamp(String epochMicros) {
        return Optional.ofNullable(epochMicros)
            .map(Long::parseLong)
            .map(DateTimeUtils::formatSinkMicrosTimestamp)
            .orElse(null);
    }

    public static Timestamp formatSinkNanosTimestamp(Long epochNanos) {
        return Optional.ofNullable(epochNanos)
            .map(
                nanos -> {
                    long epochSeconds = nanos / NANOSECONDS_PER_SECOND;
                    int nanosComponent = (int) (nanos % NANOSECONDS_PER_SECOND);
                    return Timestamp.from(
                        Instant.ofEpochSecond(epochSeconds, nanosComponent));
                    })
            .orElse(null);
    }

    public static Timestamp formatSinkNanosTimestamp(String epochNanos) {
        return Optional.ofNullable(epochNanos)
            .map(BigInteger::new)
            .map(
                nanos -> {
                    BigInteger seconds =
                        nanos.divide(BigInteger.valueOf(NANOSECONDS_PER_SECOND));
                    BigInteger nanosComponent =
                        nanos.mod(BigInteger.valueOf(NANOSECONDS_PER_SECOND));
                    return Timestamp.from(
                        Instant.ofEpochSecond(
                            seconds.longValue(), nanosComponent.intValue()));
                    })
            .orElse(null);
    }

    private static Long convertToEpochMicros(Timestamp t) {
        Long epochMillis = TimeUnit.SECONDS.toMicros(t.getTime() / MILLISECONDS_PER_SECOND);
        Long microsComponent = t.getNanos() / NANOSECONDS_PER_MICROSECOND;
        return epochMillis + microsComponent;
    }

    private static String convertToEpochNanosBigInt(Timestamp t) {
        BigInteger seconds = BigInteger.valueOf(t.getTime() / MILLISECONDS_PER_SECOND);
        BigInteger nanos = BigInteger.valueOf(t.getNanos());
        BigInteger totalNanos =
            seconds.multiply(BigInteger.valueOf(NANOSECONDS_PER_SECOND)).add(nanos);
        return totalNanos.toString();
    }

    public static Long toEpochMicros(Timestamp timestamp) {
        return Optional.ofNullable(timestamp).map(DateTimeUtils::convertToEpochMicros).orElse(null);
    }

    private static Long convertToEpochNanos(Timestamp t) {
        Long epochMillis = TimeUnit.SECONDS.toNanos(t.getTime() / MILLISECONDS_PER_SECOND);
        Long nanosInSecond = TimeUnit.NANOSECONDS.toNanos(t.getNanos());
        return epochMillis + nanosInSecond;
    }

    public static Long toEpochNanos(Timestamp timestamp) {
        return Optional.ofNullable(timestamp).map(DateTimeUtils::convertToEpochNanos).orElse(null);
    }

    public static String toEpochMicrosString(Timestamp timestamp) {
        return Optional.ofNullable(timestamp)
            .map(DateTimeUtils::convertToEpochMicros)
            .map(String::valueOf)
            .orElse(null);
    }

    public static String toEpochNanosString(Timestamp timestamp) {
        return Optional.ofNullable(timestamp)
            .map(DateTimeUtils::convertToEpochNanosBigInt)
            .map(String::valueOf)
            .orElse(null);
    }

    public static String toIsoDateMicrosTimeString(Timestamp timestamp, ZoneId zoneId) {
        return Optional.ofNullable(timestamp)
            .map(Timestamp::toInstant)
            .map(t -> t.atZone(zoneId))
            .map(t -> t.format(ISO_DATE_TIME_MICROS_FORMAT))
            .orElse(null);
    }

    public static String toIsoDateTimeString(Timestamp timestamp, ZoneId zoneId) {
        return Optional.ofNullable(timestamp)
            .map(Timestamp::toInstant)
            .map(t -> t.atZone(zoneId))
            .map(t -> t.format(ISO_DATE_TIME_NANOS_FORMAT))
            .orElse(null);
    }

    public static Timestamp toMicrosTimestamp(Long micros) {
        return Optional.ofNullable(micros)
            .map(
                m -> {
                    Timestamp ts = new Timestamp(micros / MICROSECONDS_PER_MILLISECOND);
                    long remainderMicros = micros % MICROSECONDS_PER_MILLISECOND;
                    ts.setNanos(
                        ts.getNanos()
                            + (int)
                                (remainderMicros
                                                    * NANOSECONDS_PER_MICROSECOND));
                    return ts;
                    })
            .orElse(null);
    }

    public static Timestamp toMicrosTimestamp(String micros) throws NumberFormatException {
        return Optional.ofNullable(micros)
            .map(Long::parseLong)
            .map(DateTimeUtils::toMicrosTimestamp)
            .orElse(null);
    }

    public static Timestamp toTimestamp(Long nanos) {
        return Optional.ofNullable(nanos)
            .map(
                n -> {
                    Timestamp ts = new Timestamp(nanos / NANOSECONDS_PER_MILLISECOND);
                    ts.setNanos((int) (nanos % NANOSECONDS_PER_SECOND));
                    return ts;
                    })
            .orElse(null);
    }

    public static Timestamp toTimestamp(BigInteger nanos) {
        return Optional.ofNullable(nanos)
            .map(
                n -> {
                    long milliseconds =
                        n.divide(BigInteger.valueOf(NANOSECONDS_PER_MILLISECOND))
                            .longValue();
                    int nanoseconds =
                        n.mod(BigInteger.valueOf(NANOSECONDS_PER_SECOND)).intValue();
                    Timestamp ts = new Timestamp(milliseconds);
                    ts.setNanos(nanoseconds);
                    return ts;
                    })
            .orElse(null);
    }

    public static Timestamp toTimestamp(String nanos) {
        return Optional.ofNullable(nanos)
            .map(BigInteger::new)
            .map(DateTimeUtils::toTimestamp)
            .orElse(null);
    }

    public static Timestamp toTimestampFromIsoDateMicrosTime(String isoDT, ZoneId zoneId) {
        return Optional.ofNullable(isoDT)
            .map(i -> LocalDateTime.parse(isoDT, ISO_DATE_TIME_MICROS_FORMAT))
            .map(t -> t.atZone(zoneId))
            .map(ChronoZonedDateTime::toInstant)
            .map(Timestamp::from)
            .orElse(null);
    }

    public static Timestamp toTimestampFromIsoDateTime(String isoDT, ZoneId zoneId) {
        return Optional.ofNullable(isoDT)
            .map(i -> LocalDateTime.parse(isoDT, ISO_DATE_TIME_NANOS_FORMAT))
            .map(t -> t.atZone(zoneId))
            .map(ChronoZonedDateTime::toInstant)
            .map(Timestamp::from)
            .orElse(null);
    }

    public static java.sql.Date convertToLegacyDate(Date sqlDate, ZoneId zoneId) {
        if (sqlDate == null) {
            return null;
        } else {
            Timestamp ts = convertToLegacyTimestamp(new Timestamp(sqlDate.getTime()), zoneId);
            return new java.sql.Date(ts.getTime());
        }
    }

    public static java.sql.Date convertToModernDate(java.sql.Date sqlDate, ZoneId zoneId) {
        if (sqlDate == null) {
            return null;
        } else {
            Timestamp ts = convertToModernTimestamp(new Timestamp(sqlDate.getTime()), zoneId);
            return new java.sql.Date(ts.getTime());
        }
    }

    public static Timestamp convertToModernTimestamp(Timestamp ts, ZoneId zoneId) {
        if (ts == null) {
            return null;
        } else {
            Calendar cal = Calendar.getInstance(TimeZone.getTimeZone(zoneId));
            cal.setTimeInMillis(ts.getTime());
            int era = cal.get(0);
            int year = cal.get(1);
            int isoYear = era == 0 ? 1 - year : year;
            LocalDateTime ldt =
                LocalDateTime.of(
                    isoYear,
                    cal.get(2) + 1,
                    cal.get(5),
                    cal.get(11),
                    cal.get(12),
                    cal.get(13),
                    ts.getNanos());
            long epochMillis = ldt.atZone(zoneId).toInstant().toEpochMilli();
            return new Timestamp(epochMillis);
        }
    }

    public static Timestamp convertToLegacyTimestamp(Timestamp ts, ZoneId zoneId) {
        if (ts == null) {
            return null;
        } else {
            LocalDateTime ldt = LocalDateTime.ofInstant(ts.toInstant(), zoneId);
            GregorianCalendar cal =
                new GregorianCalendar(TimeZone.getTimeZone(zoneId), Locale.ROOT);
            cal.setLenient(false);
            int y = ldt.getYear();
            if (y <= 0) {
                cal.set(0, 0);
                cal.set(1, 1 - y);
            } else {
                cal.set(0, 1);
                cal.set(1, y);
            }

            cal.set(2, ldt.getMonthValue() - 1);
            cal.set(5, ldt.getDayOfMonth());
            cal.set(11, ldt.getHour());
            cal.set(12, ldt.getMinute());
            cal.set(13, ldt.getSecond());
            cal.set(14, ldt.getNano() / (int) NANOSECONDS_PER_MILLISECOND);
            Timestamp out = new Timestamp(cal.getTimeInMillis());
            out.setNanos(ldt.getNano());
            return out;
        }
    }

    public static Timestamp convertToLegacyTimestamp(Date ts, ZoneId zoneId) {
        return ts == null ? null : convertToLegacyTimestamp(new Timestamp(ts.getTime()), zoneId);
    }

    private DateTimeUtils() {
    }
}

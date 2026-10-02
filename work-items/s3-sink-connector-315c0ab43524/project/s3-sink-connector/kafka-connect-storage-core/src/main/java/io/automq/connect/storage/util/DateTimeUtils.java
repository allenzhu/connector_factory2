package io.automq.connect.storage.util;

import org.joda.time.DateTime;
import org.joda.time.DateTimeZone;
import org.joda.time.Duration;

public class DateTimeUtils {

    /**
     * Calculates next period of periodMs after currentTimeMs starting from midnight in given
     * timeZone. If the next period is in next day then 12am of next day will be returned
     *
     * @param currentTimeMs time to calculate at
     * @param periodMs period in ms
     * @param timeZone timezone to get midnight time
     * @return timestamp in ms
     */
    public static long getNextTimeAdjustedByDay(
            long currentTimeMs, long periodMs, DateTimeZone timeZone) {
        DateTime currentDT = new DateTime(currentTimeMs).withZone(timeZone);
        DateTime startOfDayDT = currentDT.withTimeAtStartOfDay();
        DateTime startOfNextDayDT = startOfDayDT.plusDays(1);
        Duration currentDayDuration = new Duration(startOfDayDT, startOfNextDayDT);
        long todayInMs = currentDayDuration.getMillis();

        long startOfDay = startOfDayDT.getMillis();
        long nextPeriodOffset = ((currentTimeMs - startOfDay) / periodMs + 1) * periodMs;
        long offset = Math.min(nextPeriodOffset, todayInMs);
        return startOfDay + offset;
    }
}

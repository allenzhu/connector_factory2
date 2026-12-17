package io.automq.connect.aws.redshift.jdbc.source;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Timestamp;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

public class TimestampIncrementingOffset {
    private static final Logger log = LoggerFactory.getLogger(JdbcSourceTask.class);
    static final String INCREMENTING_FIELD = "incrementing";
    static final String TIMESTAMP_FIELD = "timestamp";
    static final String TIMESTAMP_NANOS_FIELD = "timestamp_nanos";
    private final Long incrementingOffset;
    private final Timestamp timestampOffset;

    public TimestampIncrementingOffset(Timestamp timestampOffset, Long incrementingOffset) {
        this.timestampOffset = timestampOffset;
        this.incrementingOffset = incrementingOffset;
    }

    public long getIncrementingOffset() {
        return this.incrementingOffset == null ? -1L : this.incrementingOffset;
    }

    public Timestamp getTimestampOffset() {
        return this.timestampOffset != null ? this.timestampOffset : new Timestamp(0L);
    }

    public boolean hasTimestampOffset() {
        return this.timestampOffset != null;
    }

    public Map<String, Object> toMap() {
        Map<String, Object> map = new HashMap<>(3);
        if (this.incrementingOffset != null) {
            map.put("incrementing", this.incrementingOffset);
        }

        if (this.timestampOffset != null) {
            map.put("timestamp", this.timestampOffset.getTime());
            map.put("timestamp_nanos", (long) this.timestampOffset.getNanos());
        }

        return map;
    }

    public static TimestampIncrementingOffset fromMap(Map<String, ?> map) {
        if (map != null && !map.isEmpty()) {
            Long incr = (Long) map.get("incrementing");
            Long millis = (Long) map.get("timestamp");
            Timestamp ts = null;
            if (millis != null) {
                log.trace("millis is not null");
                ts = new Timestamp(millis);
                Long nanos = (Long) map.get("timestamp_nanos");
                if (nanos != null) {
                    log.trace("Nanos is not null");
                    ts.setNanos(nanos.intValue());
                }
            }

            return new TimestampIncrementingOffset(ts, incr);
        } else {
            return new TimestampIncrementingOffset(null, null);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        } else if (o != null && this.getClass() == o.getClass()) {
            TimestampIncrementingOffset that = (TimestampIncrementingOffset) o;
            return Objects.equals(this.incrementingOffset, that.incrementingOffset)
                && Objects.equals(this.timestampOffset, that.timestampOffset);
        } else {
            return false;
        }
    }

    @Override
    public int hashCode() {
        int result = this.incrementingOffset != null ? this.incrementingOffset.hashCode() : 0;
        return 31 * result + (this.timestampOffset != null ? this.timestampOffset.hashCode() : 0);
    }
}

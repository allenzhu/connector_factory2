package io.automq.connect.utils.retry;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Compact representation of comma-separated HTTP status code ranges. */
public final class RetriableHttpStatusCodes {
    static final int MAX_STATUS_CODE = 598;
    private final List<Segment> segments;

    private RetriableHttpStatusCodes(List<Segment> segments) {
        this.segments = List.copyOf(segments);
    }

    public static RetriableHttpStatusCodes fromString(String value) {
        if (value == null || value.trim().isEmpty()) {
            return new RetriableHttpStatusCodes(List.of());
        }
        List<Segment> parsed = new ArrayList<>();
        for (String raw : value.split(",", -1)) {
            parsed.add(Segment.parse(raw));
        }
        parsed.sort(Comparator.comparingInt(segment -> segment.start));
        List<Segment> merged = new ArrayList<>();
        for (Segment segment : parsed) {
            if (merged.isEmpty() || segment.start > merged.get(merged.size() - 1).end + 1) {
                merged.add(segment);
            } else {
                Segment last = merged.get(merged.size() - 1);
                last.end = Math.max(last.end, segment.end);
            }
        }
        return new RetriableHttpStatusCodes(merged);
    }

    public boolean shouldRetry(int code) {
        for (Segment segment : segments) {
            if (code < segment.start) {
                return false;
            }
            if (code <= segment.end) {
                return true;
            }
        }
        return false;
    }

    private static final class Segment {
        private final int start;
        private int end;

        private Segment(int start, int end) {
            if (start < 100 || end > MAX_STATUS_CODE || start > end) {
                throw new IllegalArgumentException(
                        "Invalid HTTP status code range: " + start + "-" + end);
            }
            this.start = start;
            this.end = end;
        }

        private static Segment parse(String raw) {
            String[] parts = raw.trim().split("-", -1);
            try {
                if (parts.length == 1) {
                    int code = Integer.parseInt(parts[0]);
                    return new Segment(code, code);
                }
                if (parts.length == 2) {
                    int start = Integer.parseInt(parts[0]);
                    int end = parts[1].isEmpty() ? MAX_STATUS_CODE : Integer.parseInt(parts[1]);
                    return new Segment(start, end);
                }
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("Invalid segment: " + raw, e);
            }
            throw new IllegalArgumentException("Invalid segment: " + raw);
        }
    }
}

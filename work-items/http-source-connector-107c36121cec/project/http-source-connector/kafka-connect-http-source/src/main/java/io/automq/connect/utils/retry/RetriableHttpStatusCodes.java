package io.automq.connect.utils.retry;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Collectors;

public class RetriableHttpStatusCodes {
    static final int MAX_STATUS_CODE = 598;
    TreeSet<Segment> segments = new TreeSet();

    private RetriableHttpStatusCodes(List<Segment> segments) {
        this.segments.addAll(segments);
    }

    private static List<Segment> mergeSortedSegments(List<Segment> segmentList) {
        Segment cur = null;
        ArrayList<Segment> ret = new ArrayList<Segment>();
        for (Segment s : segmentList) {
            if (cur == null) {
                cur = s;
                continue;
            }
            if (s.start > cur.end + 1) {
                ret.add(cur);
                cur = s;
                continue;
            }
            cur.start = Math.min(cur.start, s.start);
            cur.end = Math.max(cur.end, s.end);
        }
        if (cur != null) {
            ret.add(cur);
        }
        return ret;
    }

    public static RetriableHttpStatusCodes fromString(String value) {
        if (value == null || value.trim().isEmpty()) {
            return new RetriableHttpStatusCodes(Collections.emptyList());
        }
        String[] rawSegments = value.split(",", -1);
        List<Segment> segmentList =
                Arrays.stream(rawSegments)
                        .map(Segment::fromString)
                        .sorted()
                        .collect(Collectors.toList());
        segmentList = RetriableHttpStatusCodes.mergeSortedSegments(segmentList);
        return new RetriableHttpStatusCodes(segmentList);
    }

    public boolean shouldRetry(int code) {
        Segment seg = this.segments.floor(new Segment(code, code));
        return seg != null && seg.contains(code);
    }

    private static class Segment implements Comparable<Segment> {
        int start;
        int end;

        Segment(int start, int end) {
            if (start > end) {
                throw new IllegalArgumentException(
                        String.format(
                                "Segment start (%d) must be less than or equal to end (%d)",
                                start, end));
            }
            if (end > 598) {
                throw new IllegalArgumentException("Not a valid HTTP status code: " + end);
            }
            this.start = start;
            this.end = end;
        }

        public static Segment fromString(String str) {
            String[] parts = str.trim().split("-", -1);
            try {
                if (parts.length == 1) {
                    return new Segment(Integer.parseInt(parts[0]), Integer.parseInt(parts[0]));
                }
                if (parts.length == 2) {
                    String end = parts[1];
                    return new Segment(
                            Integer.parseInt(parts[0]),
                            end.isEmpty() ? 598 : Integer.parseInt(parts[1]));
                }
                throw new IllegalArgumentException("Invalid number of parts: " + parts.length);
            } catch (Exception e) {
                throw new IllegalArgumentException("Invalid segment: " + str, e);
            }
        }

        public boolean contains(int query) {
            return query >= this.start && query <= this.end;
        }

        @Override
        public int compareTo(Segment that) {
            if (this == that) {
                return 0;
            }
            return this.start - that.start;
        }
    }
}

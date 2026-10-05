package io.automq.connect.cloud.storage.source.util;

import org.apache.kafka.connect.source.SourceRecord;

public class SourceRecordOffset {
    private final SourceRecord record;
    private final long offset;
    private final boolean eof;

    public SourceRecordOffset(SourceRecord record, long offset, boolean eof) {
        this.record = record;
        this.offset = offset;
        this.eof = eof;
    }

    public SourceRecord getRecord() {
        return this.record;
    }

    public long getOffset() {
        return this.offset;
    }

    public boolean isEof() {
        return this.eof;
    }
}

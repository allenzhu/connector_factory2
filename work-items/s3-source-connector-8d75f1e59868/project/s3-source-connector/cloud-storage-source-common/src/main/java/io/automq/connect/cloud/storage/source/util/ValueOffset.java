package io.automq.connect.cloud.storage.source.util;

import org.apache.kafka.connect.data.SchemaAndValue;

public class ValueOffset {
    private final SchemaAndValue record;
    private final long offset;
    private final boolean eof;

    public ValueOffset(SchemaAndValue record, long offset, boolean eof) {
        this.record = record;
        this.offset = offset;
        this.eof = eof;
    }

    public SchemaAndValue getRecord() {
        return this.record;
    }

    public long getOffset() {
        return this.offset;
    }

    public boolean isEof() {
        return this.eof;
    }
}

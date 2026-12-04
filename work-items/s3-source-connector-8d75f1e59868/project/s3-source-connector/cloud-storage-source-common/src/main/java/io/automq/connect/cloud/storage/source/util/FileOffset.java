package io.automq.connect.cloud.storage.source.util;

import java.util.Objects;

public class FileOffset {
    private String filename;
    private long offset;
    private boolean eof;

    public FileOffset(String filename, long offset, boolean eof) {
        this.filename = filename;
        this.offset = offset;
        this.eof = eof;
    }

    public FileOffset(FileOffset other) {
        this.filename = other.filename;
        this.offset = other.offset;
        this.eof = other.eof;
    }

    public static FileOffset emptyOffset() {
        return new FileOffset(null, 0L, true);
    }

    public String filename() {
        return this.filename;
    }

    public long offset() {
        return this.offset;
    }

    public boolean eof() {
        return this.eof;
    }

    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || this.getClass() != o.getClass()) {
            return false;
        }
        FileOffset that = (FileOffset) o;
        return this.offset == that.offset
            && this.eof == that.eof
            && Objects.equals(this.filename, that.filename);
    }

    public int hashCode() {
        return Objects.hash(this.filename, this.offset, this.eof);
    }

    public String toString() {
        return "FileOffset{filename='"
            + this.filename
            + '\''
            + ", offset="
            + this.offset
            + ", eof="
            + this.eof
            + '}';
    }
}

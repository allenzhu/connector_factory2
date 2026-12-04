package io.automq.connect.parquet.format.reader;

import io.automq.connect.cloud.storage.inputstream.CloudObjectInputStream;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.parquet.io.DelegatingSeekableInputStream;

import java.io.EOFException;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;

public class ParquetSeekableStream extends DelegatingSeekableInputStream {
    private InputStream inputStream;
    private long position;

    ParquetSeekableStream(InputStream inputStream) {
        super(inputStream);
        this.inputStream = inputStream;
        this.position = 0L;
    }

    public long getPos() throws IOException {
        return this.position;
    }

    public void seek(long l) throws IOException {
        if (this.inputStream instanceof FSDataInputStream) {
            ((FSDataInputStream) this.inputStream).seek(l);
        } else if (this.inputStream instanceof FileInputStream) {
            if (l < 0L) {
                throw new EOFException("Cannot seek to a negative offset");
            }
            ((FileInputStream) this.inputStream).getChannel().position(l);
        } else if (this.inputStream instanceof CloudObjectInputStream) {
            ((CloudObjectInputStream) this.inputStream).seek((int) l);
        }
        this.position = l;
    }
}

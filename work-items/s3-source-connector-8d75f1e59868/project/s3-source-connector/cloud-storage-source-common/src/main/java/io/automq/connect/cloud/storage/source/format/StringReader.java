package io.automq.connect.cloud.storage.source.format;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;

public class StringReader implements Iterator<StringReader.StringRecord> {
    private static final Logger log = LoggerFactory.getLogger(StringReader.class);
    private final BufferedReader bufferedReader;
    private String nextLine;
    private long currentOffset = 0L;

    public StringReader(InputStream inputStream, int readBufferSize) throws IOException {
        this.bufferedReader =
            new BufferedReader(
                new InputStreamReader(inputStream, StandardCharsets.UTF_8), readBufferSize);
        this.nextLine = this.bufferedReader.readLine();
    }

    public long getCurrentOffset() {
        return this.currentOffset;
    }

    @Override
    public boolean hasNext() {
        return this.nextLine != null;
    }

    @Override
    public StringRecord next() {
        if (!this.hasNext()) {
            throw new ConnectException("No more records available");
        }
        try {
            String currentLine = this.nextLine;
            long recordOffset = this.currentOffset++;
            this.nextLine = this.bufferedReader.readLine();
            return new StringRecord(currentLine, recordOffset);
        } catch (IOException e) {
            throw new ConnectException("Failed to read next string record", e);
        }
    }

    public static class StringRecord {
        private final String line;
        private final long offset;

        StringRecord(String line, long offset) {
            this.line = line;
            this.offset = offset;
        }

        public String getLine() {
            return this.line;
        }

        public long getOffset() {
            return this.offset;
        }
    }
}

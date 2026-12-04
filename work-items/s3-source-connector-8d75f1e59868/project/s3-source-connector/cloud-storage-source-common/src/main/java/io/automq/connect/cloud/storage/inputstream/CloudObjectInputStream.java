package io.automq.connect.cloud.storage.inputstream;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;

public class CloudObjectInputStream extends ByteArrayInputStream {
    private static final int MAX_BYTES_TO_READ = 16384;

    public CloudObjectInputStream(byte[] byteBuffer) {
        super(byteBuffer);
    }

    public void seek(int pos) {
        this.pos = pos;
    }

    public static class Builder {
        private final InputStream inputStream;

        public Builder(InputStream inputStream) {
            this.inputStream = inputStream;
        }

        public CloudObjectInputStream build() throws IOException {
            return new CloudObjectInputStream(this.readAsByteArray(this.inputStream));
        }

        private byte[] readAsByteArray(InputStream inputStream) throws IOException {
            int numBytesRead;
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            byte[] data = new byte[16384];
            while ((numBytesRead = inputStream.read(data, 0, data.length)) != -1) {
                buffer.write(data, 0, numBytesRead);
            }
            return buffer.toByteArray();
        }
    }
}

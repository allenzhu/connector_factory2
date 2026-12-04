package io.automq.connect.gcs.storage;

import com.google.cloud.WriteChannel;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import io.automq.connect.gcs.GcsSinkConnectorConfig;
import io.automq.connect.gcs.errors.FileExistsException;
import io.automq.connect.gcs.format.avro.AvroFormat;
import io.automq.connect.gcs.format.bytearray.ByteArrayFormat;
import io.automq.connect.gcs.format.json.JsonFormat;
import io.automq.connect.gcs.format.parquet.ParquetFormat;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.HashMap;
import org.apache.parquet.io.PositionOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GcsOutputStream extends PositionOutputStream {
    private static final Logger log = LoggerFactory.getLogger(GcsOutputStream.class);
    private static final String AVRO_MIME_TYPE = "avro/binary";
    private static final String DEFAULT_MIME_TYPE = "application/octet-stream";
    private static final String JSON_MIME_TYPE = "application/json";
    private static final String PARQUET_MIME_TYPE = "application/x-parquet";
    private static final HashMap<Class, String> FORMAT_TO_MIME_TYPE = new HashMap();
    private boolean closed = false;
    private ByteBuffer buffer;
    private final CompressionType compressionType;
    private long position;
    private MultipartUpload multiPartUpload;
    private volatile OutputStream compressionFilter;
    private final Storage gcs;
    private final String bucket;
    private final String key;
    private String mimeType;
    private final boolean enableConditionalWrites;

    public GcsOutputStream(String key, GcsSinkConnectorConfig conf, Storage gcs) {
        this.buffer = ByteBuffer.allocate(conf.getPartSize());
        this.compressionType = conf.getCompressionType();
        this.position = 0L;
        this.multiPartUpload = null;
        this.gcs = gcs;
        this.bucket = conf.getBucketName();
        this.key = key;
        this.mimeType = FORMAT_TO_MIME_TYPE.getOrDefault(conf.formatClass(), DEFAULT_MIME_TYPE);
        this.enableConditionalWrites = conf.shouldEnableConditionalWrites();
        log.debug("Create GcsOutputStream for bucket '{}'", (Object)this.bucket);
    }

    public void write(int b) throws IOException {
        this.buffer.put((byte)b);
        if (!this.buffer.hasRemaining()) {
            this.uploadPart();
        }
        ++this.position;
    }

    public void write(byte[] b, int off, int len) throws IOException {
        if (b == null) {
            throw new NullPointerException();
        }
        if (GcsOutputStream.outOfRange(off, b.length) || len < 0 || GcsOutputStream.outOfRange(off + len, b.length)) {
            throw new IndexOutOfBoundsException();
        }
        if (len == 0) {
            return;
        }
        if (this.buffer.remaining() <= len) {
            int firstPart = this.buffer.remaining();
            this.buffer.put(b, off, firstPart);
            this.position += (long)firstPart;
            this.uploadPart();
            this.write(b, off + firstPart, len - firstPart);
        } else {
            this.buffer.put(b, off, len);
            this.position += (long)len;
        }
    }

    private static boolean outOfRange(int off, int len) {
        return off < 0 || off > len;
    }

    private void uploadPart() throws IOException {
        if (this.multiPartUpload == null) {
            log.debug("Begin new resumable multipart upload for bucket '{}'", (Object)this.bucket);
            this.multiPartUpload = new MultipartUpload(this.mimeType, this.compressionType.getEncoding());
        }
        try {
            this.multiPartUpload.uploadPart(this.buffer);
        }
        catch (Exception e) {
            if (this.multiPartUpload != null) {
                this.multiPartUpload.abort();
            }
            throw new IOException("Multipart upload failed: ", e);
        }
        this.buffer.clear();
    }

    public void commit() throws IOException {
        if (this.closed) {
            log.warn("Tried to commit data for bucket '{}' on a closed stream. Ignoring.", (Object)this.bucket);
            return;
        }
        try {
            this.compressionType.finalize(this.compressionFilter);
            if (this.buffer.hasRemaining()) {
                this.uploadPart();
            }
            this.multiPartUpload.complete();
        }
        catch (StorageException | IOException e) {
            this.multiPartUpload.completeError((Exception)e);
        }
        finally {
            this.buffer.clear();
            this.multiPartUpload = null;
            this.internalClose();
        }
    }

    public void close() throws IOException {
        this.internalClose();
    }

    private void internalClose() throws IOException {
        if (this.closed) {
            return;
        }
        this.closed = true;
        if (this.multiPartUpload != null) {
            this.multiPartUpload.abort();
            log.debug("Multipart upload aborted for bucket '{}'.", (Object)this.bucket);
        }
        super.close();
    }

    public OutputStream wrapForCompression() {
        if (this.compressionFilter == null) {
            this.compressionFilter = this.compressionType.wrapForOutput((OutputStream)((Object)this));
        }
        return this.compressionFilter;
    }

    public long getPos() {
        return this.position;
    }

    static {
        FORMAT_TO_MIME_TYPE.put(AvroFormat.class, AVRO_MIME_TYPE);
        FORMAT_TO_MIME_TYPE.put(ByteArrayFormat.class, DEFAULT_MIME_TYPE);
        FORMAT_TO_MIME_TYPE.put(JsonFormat.class, JSON_MIME_TYPE);
        FORMAT_TO_MIME_TYPE.put(ParquetFormat.class, PARQUET_MIME_TYPE);
    }

    private class MultipartUpload {
        private WriteChannel writer;
        private BlobId uploadId;
        private final String contentType;
        private final String contentEncoding;

        public String toString() {
            return String.format("MultipartUpload for bucket '%s'", GcsOutputStream.this.bucket);
        }

        public MultipartUpload(String contentType, String contentEncoding) {
            this.uploadId = BlobId.of((String)GcsOutputStream.this.bucket, (String)GcsOutputStream.this.key);
            this.contentType = contentType;
            this.contentEncoding = contentEncoding;
            log.debug("Initiated {}", (Object)this.toString());
        }

        public void uploadPart(ByteBuffer content) throws IOException {
            if (this.writer == null) {
                BlobInfo.Builder builder = BlobInfo.newBuilder(
                    (String)GcsOutputStream.this.bucket,
                    (String)GcsOutputStream.this.key
                );
                BlobInfo blobInfo = builder.setContentType(this.contentType)
                                           .setContentEncoding(this.contentEncoding)
                                           .build();
                if (GcsOutputStream.this.enableConditionalWrites) {
                    Storage.BlobWriteOption precondition = Storage.BlobWriteOption.doesNotExist();
                    this.writer = GcsOutputStream.this.gcs.writer(
                        blobInfo,
                        new Storage.BlobWriteOption[]{precondition}
                    );
                } else {
                    this.writer = GcsOutputStream.this.gcs.writer(blobInfo, new Storage.BlobWriteOption[0]);
                }
            }
            try {
                this.writer.write(ByteBuffer.wrap(content.array(), 0, content.position()));
            }
            catch (StorageException e) {
                log.error("Failed to perform multipart upload for bucket '{}', GCS status code {}",
                    GcsOutputStream.this.bucket, e.getCode(), e);
                if (e.getCode() == 412) {
                    throw new FileExistsException("File already exists");
                }
                throw e;
            }
            catch (Exception e) {
                throw new IOException(e);
            }
        }

        public void complete() throws IOException {
            log.debug("Completing {}", (Object)this.toString());
            try {
                this.writer.close();
            }
            catch (StorageException e) {
                log.error("Failed to complete multipart upload for bucket '{}', GCS status code {}",
                    GcsOutputStream.this.bucket, e.getCode(), e);
                if (e.getCode() == 412) {
                    throw new FileExistsException("File already exists");
                }
                throw e;
            }
            catch (Exception e) {
                throw new IOException(e);
            }
        }

        public void abort() {
            log.debug("Aborted {}", (Object)this.toString());
        }

        public void completeError(Exception e) throws IOException {
            log.error("Failed to complete resumable multipart upload for bucket '{}'", GcsOutputStream.this.bucket, e);
            throw new IOException("Resumable multiPartUpload failed to complete. Cause: " + e.getClass().getName());
        }
    }
}

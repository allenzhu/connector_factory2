package io.automq.connect.s3.source;

import io.automq.connect.cloud.storage.source.StorageObject;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.io.InputStream;
import java.time.Instant;

public class S3StorageObject implements StorageObject {
    private static final Logger log = LoggerFactory.getLogger(S3StorageObject.class);
    private static final long LENGTH_ZERO = 0L;
    private final GetObjectResponse s3Response;
    private final InputStream s3ObjectContent;
    private final String objectKey;

    public S3StorageObject(ResponseInputStream<GetObjectResponse> s3ResponseStream, String key) {
        this.s3Response = (GetObjectResponse) s3ResponseStream.response();
        this.s3ObjectContent = s3ResponseStream;
        this.objectKey = key;
    }

    public long getContentLength() {
        if (this.isEmpty() || this.s3Response.contentLength() == null) {
            return 0L;
        }
        return this.s3Response.contentLength();
    }

    public String getKey() {
        return this.objectKey != null ? this.objectKey : "";
    }

    public InputStream getObjectContent() {
        return !this.isEmpty() ? this.s3ObjectContent : null;
    }

    public Object getObjectMetadata() {
        return !this.isEmpty() ? this.s3Response.contentLength() : null;
    }

    public Instant getLastModifiedTime() {
        if (this.s3Response == null || this.s3Response.lastModified() == null) {
            return null;
        }
        return this.s3Response.lastModified();
    }

    public void close() {
        try {
            if (this.s3ObjectContent != null) {
                this.s3ObjectContent.close();
            }
        } catch (Exception e) {
            log.error("Error closing S3 object stream:", (Throwable) e);
        }
    }

    private boolean isEmpty() {
        if (this.s3Response == null) {
            return true;
        }
        Long contentLength = this.s3Response.contentLength();
        return contentLength == null || contentLength == 0L;
    }
}

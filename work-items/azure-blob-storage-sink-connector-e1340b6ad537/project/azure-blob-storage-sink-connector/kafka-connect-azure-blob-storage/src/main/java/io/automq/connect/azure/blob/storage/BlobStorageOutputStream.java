package io.automq.connect.azure.blob.storage;

import com.google.common.base.Preconditions;
import com.microsoft.azure.storage.blob.BlobAccessConditions;
import com.microsoft.azure.storage.blob.BlockBlobURL;
import com.microsoft.azure.storage.blob.ContainerURL;
import com.microsoft.azure.storage.blob.StorageException;
import com.microsoft.azure.storage.blob.models.BlockBlobCommitBlockListResponse;
import com.microsoft.azure.storage.blob.models.BlockBlobStageBlockResponse;
import com.microsoft.azure.storage.blob.models.ModifiedAccessConditions;
import com.microsoft.azure.storage.blob.models.StorageErrorCode;
import com.microsoft.rest.v2.RestResponse;

import io.automq.connect.azure.blob.AzureBlobStorageSinkConnectorConfig;
import io.automq.connect.azure.storage.AzureStorageOutputStream;
import io.automq.connect.azure.storage.CompressionType;
import io.automq.connect.azure.storage.errors.AzureFileExistsException;
import io.reactivex.Flowable;
import io.reactivex.Single;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.text.MessageFormat;
import java.util.Base64;
import java.util.LinkedList;
import java.util.List;
import java.util.UUID;

public class BlobStorageOutputStream extends AzureStorageOutputStream {
    private static final Logger log = LoggerFactory.getLogger(BlobStorageOutputStream.class);
    private static final StorageErrorCode BLOB_ALREADY_EXISTS_ERROR =
            StorageErrorCode.BLOB_ALREADY_EXISTS;
    private final BlockBlobURL blob;
    private final String bucket;
    private final String key;
    private long position;
    private boolean closed;
    private List<String> ids = new LinkedList<String>();
    private final CompressionType compressionType;
    private volatile OutputStream compressionFilter;
    private final boolean enableConditionalWrites;
    protected final int partSize;
    protected ByteBuffer buffer;

    public BlobStorageOutputStream(
            String key, AzureBlobStorageSinkConnectorConfig conf, ContainerURL container) {
        this.bucket = conf.containerName();
        this.compressionType = conf.compressionType();
        this.key = key;
        this.closed = false;
        this.partSize = conf.blockSize();
        Preconditions.checkArgument(
                this.partSize > 0,
                String.format("The %s must be greater than zero.", "azblob.block.size"));
        this.buffer = ByteBuffer.allocate(this.partSize);
        this.blob = container.createBlockBlobURL(key);
        this.position = 0L;
        this.enableConditionalWrites = conf.shouldEnableConditionalWrites();
    }

    private static boolean isNotOutOfRange(int off, int len) {
        return off >= 0 && off <= len;
    }

    @Override
    public void write(int b) throws IOException {
        this.buffer.put((byte) b);
        if (!this.buffer.hasRemaining()) {
            this.uploadPart();
        }
        ++this.position;
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        Preconditions.checkNotNull(b, "Byte Array b to write to OutputStream should not be null.");
        Preconditions.checkArgument(
                BlobStorageOutputStream.isNotOutOfRange(off, b.length),
                "The variables should follow this rule : 0 <= off <= b.length .");
        Preconditions.checkArgument(len >= 0, "The length to write should be >= 0.");
        Preconditions.checkArgument(
                BlobStorageOutputStream.isNotOutOfRange(off + len, b.length),
                "The variables should follow this rule : 0 <= (off + len) <= b.length .");
        if (50000 <= this.ids.size()) {
            throw new ConnectException(
                    String.format(
                            "Due to the Azure constraints, you can only have a block blob of up to"
                                    + " a maximum of 50000 blocks and you've exceeded that limit. To"
                                    + " resolve the issue please either decrease your flush.size to"
                                    + " make the files smaller or increase your azblob.block.size. This"
                                    + " happened for bucket [%s].",
                            this.bucket));
        }
        if (len == 0) {
            return;
        }
        Preconditions.checkArgument(
                this.partSize > 0,
                String.format(
                        "The %s must be greater than zero, else it will cause an infinite loop.",
                        "azblob.block.size"));
        if (this.buffer.remaining() <= len) {
            int firstPart = this.buffer.remaining();
            this.buffer.put(b, off, firstPart);
            this.position += (long) firstPart;
            this.uploadPart();
            this.write(b, off + firstPart, len - firstPart);
        } else {
            this.buffer.put(b, off, len);
            this.position += (long) len;
        }
    }

    protected void uploadPart() throws IOException {
        this.uploadPart(this.partSize);
        this.buffer.clear();
    }

    protected void uploadPart(int size) throws IOException {
        String blockId =
                Base64.getEncoder()
                        .encodeToString(
                                UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        this.buffer.flip();
        Flowable<ByteBuffer> data = Flowable.just(this.buffer);
        BlockBlobStageBlockResponse response =
                this.blob
                        .stageBlock(blockId, data, size)
                        .onErrorResumeNext(
                                e -> {
                                    String message =
                                            MessageFormat.format(
                                                    "Failed to upload part to bucket {0}",
                                                    this.bucket);
                                    return Single.error(
                                            (Throwable) new ConnectException(message, e));
                                })
                        .blockingGet();
        if (!this.isStatusCodeOK(response)) {
            throw new ConnectException(
                    String.format(
                            "Failed to upload part to bucket %s with error %s",
                            this.bucket, response.body()));
        }
        this.ids.add(blockId);
    }

    @Override
    public void commit() throws IOException {
        try {
            this.compressionType.finalize(this.compressionFilter);
            this.uploadPart(this.buffer.position());
            this.commitBlockList();
        } catch (AzureFileExistsException e) {
            throw e;
        } catch (Exception e) {
            String message =
                    MessageFormat.format(
                            "Multipart upload failed to commitBlockList for bucket {0}",
                            this.bucket);
            throw new ConnectException(message, (Throwable) e);
        } finally {
            this.buffer.clear();
            this.internalClose();
        }
    }

    protected void commitBlockList() {
        try {
            BlockBlobCommitBlockListResponse response;
            if (this.enableConditionalWrites) {
                BlobAccessConditions precondition =
                        new BlobAccessConditions()
                                .withModifiedAccessConditions(
                                        new ModifiedAccessConditions().withIfNoneMatch("*"));
                response =
                        this.blob
                                .commitBlockList(this.ids, null, null, precondition, null)
                                .onErrorResumeNext(
                                        e -> {
                                            StorageException storageException;
                                            log.error(
                                                    "Failed to perform multipart upload to bucket"
                                                            + " {}",
                                                    (Object) this.bucket,
                                                    e);
                                            if (e instanceof StorageException
                                                    && ((storageException = (StorageException) e)
                                                    .statusCode()
                                                    == 412
                                                    || storageException.statusCode() == 409
                                                    && BLOB_ALREADY_EXISTS_ERROR
                                                    .equals(
                                                            storageException
                                                                    .errorCode()))) {
                                                return Single.error(
                                                        (Throwable)
                                                                ((Object)
                                                                        new AzureFileExistsException(
                                                                                "File already"
                                                                                        + " exists in"
                                                                                        + " bucket "
                                                                                        + this
                                                                                        .bucket)));
                                            }
                                            String message =
                                                    MessageFormat.format(
                                                            "Failed to commitBlockList to bucket"
                                                                    + " {0}",
                                                            this.bucket);
                                            return Single.error(
                                                    (Throwable) new ConnectException(message, e));
                                        })
                                .blockingGet();
            } else {
                response =
                        this.blob
                                .commitBlockList(this.ids)
                                .onErrorResumeNext(
                                        e -> {
                                            String message =
                                                    MessageFormat.format(
                                                            "Failed to commitBlockList to bucket"
                                                                    + " {0}",
                                                            this.bucket);
                                            return Single.error(
                                                    (Throwable) new ConnectException(message, e));
                                        })
                                .blockingGet();
            }
            if (!this.isStatusCodeOK(response)) {
                String message =
                        MessageFormat.format(
                                "Failed to commitBlockList to bucket {0} with error {1}",
                                this.bucket, response.body());
                throw new ConnectException(message);
            }
        } catch (AzureFileExistsException e2) {
            throw e2;
        } catch (Exception e3) {
            throw new ConnectException("Failed to commit block list", (Throwable) e3);
        }
    }

    @Override
    public void close() throws IOException {
        this.internalClose();
    }

    private void internalClose() throws IOException {
        if (this.closed) {
            return;
        }
        this.closed = true;
        super.close();
    }

    @Override
    public OutputStream wrapForCompression() {
        if (this.compressionFilter == null) {
            this.compressionFilter = this.compressionType.wrapForOutput(this);
        }
        return this.compressionFilter;
    }

    private boolean isStatusCodeOK(RestResponse response) {
        return response.statusCode() >= 200 && response.statusCode() < 300;
    }

    @Override
    public long getPos() throws IOException {
        return this.position;
    }

    @Override
    public void setCommit() {
    }
}

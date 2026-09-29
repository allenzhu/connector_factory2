package io.automq.connect.azure.blob.storage;

import com.google.common.base.Preconditions;
import com.microsoft.azure.storage.blob.BlockBlobURL;
import com.microsoft.azure.storage.blob.ContainerURL;
import com.microsoft.azure.storage.blob.GeneratedStorageClient;
import com.microsoft.azure.storage.blob.StorageException;
import com.microsoft.azure.storage.blob.models.BlockBlobCommitBlockListResponse;
import com.microsoft.azure.storage.blob.models.BlockBlobStageBlockResponse;
import com.microsoft.azure.storage.blob.models.BlockLookupList;
import com.microsoft.azure.storage.blob.models.ModifiedAccessConditions;
import com.microsoft.azure.storage.blob.models.StorageErrorCode;
import com.microsoft.azure.storage.blob.models.StorageErrorException;
import com.microsoft.rest.v2.Context;
import com.microsoft.rest.v2.RestResponse;
import com.microsoft.rest.v2.http.HttpPipeline;
import io.automq.connect.azure.blob.AzureBlobStorageSinkConnectorConfig;
import io.automq.connect.azure.storage.AzureStorageOutputStream;
import io.automq.connect.azure.storage.CompressionType;
import io.automq.connect.azure.storage.errors.AzureFileExistsException;
import io.reactivex.Flowable;
import io.reactivex.Single;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.text.MessageFormat;
import java.util.Base64;
import java.util.LinkedList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BlobStorageOutputStream extends AzureStorageOutputStream {
    private static final Logger log = LoggerFactory.getLogger(BlobStorageOutputStream.class);
    private static final StorageErrorCode BLOB_ALREADY_EXISTS_ERROR = StorageErrorCode.BLOB_ALREADY_EXISTS;
    private final BlockBlobURL blob;
    private final HttpPipeline pipeline;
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
        String key,
        AzureBlobStorageSinkConnectorConfig conf,
        ContainerURL container,
        HttpPipeline pipeline
    ) {
        super();
        this.bucket = conf.containerName();
        this.compressionType = conf.compressionType();
        this.key = key;
        this.closed = false;
        this.partSize = conf.blockSize();
        Preconditions.checkArgument(
            (this.partSize > 0 ? 1 : 0) != 0,
            (Object)String.format("The %s must be greater than zero.", "azblob.block.size")
        );
        this.buffer = ByteBuffer.allocate(this.partSize);
        this.blob = container.createBlockBlobURL(key);
        this.pipeline = Preconditions.checkNotNull(pipeline, "pipeline");
        this.position = 0L;
        this.enableConditionalWrites = conf.shouldEnableConditionalWrites();
        log.debug(
            "Create BlobStorageOutputStream for bucket '{}' key '{}' with conditional writes {}",
            new Object[]{this.bucket, key, this.enableConditionalWrites ? "enabled" : "disabled"}
        );
    }

    private static boolean isNotOutOfRange(int off, int len) {
        return off >= 0 && off <= len;
    }

    public void write(int b) throws IOException {
        this.buffer.put((byte)b);
        if (!this.buffer.hasRemaining()) {
            this.uploadPart();
        }
        ++this.position;
    }

    public void write(byte[] b, int off, int len) throws IOException {
        Preconditions.checkNotNull((Object)b, (Object)"Byte Array b to write to OutputStream should not be null.");
        Preconditions.checkArgument(
            (boolean)BlobStorageOutputStream.isNotOutOfRange(off, b.length),
            (Object)"The variables should follow this rule : 0 <= off <= b.length ."
        );
        Preconditions.checkArgument((len >= 0 ? 1 : 0) != 0, (Object)"The length to write should be >= 0.");
        Preconditions.checkArgument(
            (boolean)BlobStorageOutputStream.isNotOutOfRange(off + len, b.length),
            (Object)"The variables should follow this rule : 0 <= (off + len) <= b.length ."
        );
        if (50000 <= this.ids.size()) {
            throw new ConnectException(String.format(
                "Due to the Azure constraints, you can only have a block blob of up to a maximum of 50000 blocks "
                    + "and you've exceeded that limit. To resolve the issue please either decrease your flush.size "
                    + "to make the files smaller or increase your azblob.block.size. This happened for file [%s] "
                    + "and bucket [%s].",
                this.key,
                this.bucket
            ));
        }
        if (len == 0) {
            return;
        }
        Preconditions.checkArgument(
            (this.partSize > 0 ? 1 : 0) != 0,
            (Object)String.format(
                "The %s must be greater than zero, else it will cause an infinite loop.",
                "azblob.block.size"
            )
        );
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

    protected void uploadPart() throws IOException {
        this.uploadPart(this.partSize);
        this.buffer.clear();
    }

    protected void uploadPart(int size) throws IOException {
        String blockId = Base64.getEncoder().encodeToString(
            UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)
        );
        this.buffer.flip();
        Flowable<ByteBuffer> data = Flowable.just(this.buffer);
        BlockBlobStageBlockResponse response = this.blob.stageBlock(blockId, data, (long)size).onErrorResumeNext(e -> {
            String message = MessageFormat.format("Failed to upload part {0} to bucket {1}", this.key, this.bucket);
            return Single.error(new ConnectException(message, e));
        }).blockingGet();
        if (!this.isStatusCodeOK((RestResponse)response)) {
            throw new ConnectException(String.format(
                "Failed to upload part %s to bucket %s with error %s",
                this.key,
                this.bucket,
                response.body()
            ));
        }
        this.ids.add(blockId);
    }

    public void commit() throws IOException {
        try {
            this.compressionType.finalize(this.compressionFilter);
            this.uploadPart(this.buffer.position());
            this.commitBlockList();
            log.debug("Upload commitBlockList for bucket {} key {}", (Object)this.bucket, (Object)this.key);
        }
        catch (AzureFileExistsException e) {
            throw e;
        }
        catch (Exception e) {
            String message = MessageFormat.format(
                "Multipart upload failed to commitBlockList for bucket {0} key {1}",
                this.bucket,
                this.key
            );
            throw new ConnectException(message, (Throwable)e);
        }
        finally {
            this.buffer.clear();
            this.internalClose();
        }
    }

    protected void commitBlockList() {
        try {
            ModifiedAccessConditions accessConditions = this.enableConditionalWrites
                ? new ModifiedAccessConditions().withIfNoneMatch("*")
                : null;
            BlockBlobCommitBlockListResponse response = commitBlockListWithoutMetadataValidation(
                this.blob,
                this.pipeline,
                this.ids,
                accessConditions
            ).onErrorResumeNext(error -> {
                log.error("Failed to perform multipart upload of file {}", this.key, error);
                if (this.enableConditionalWrites && isBlobAlreadyExists(error)) {
                    return Single.error(new AzureFileExistsException("File already exists: " + this.key));
                }
                String message = MessageFormat.format(
                    "Failed to commitBlockList for file {0} to bucket {1}",
                    this.key,
                    this.bucket
                );
                return Single.error(new ConnectException(message, error));
            }).blockingGet();
            if (!this.isStatusCodeOK((RestResponse)response)) {
                String message = MessageFormat.format(
                    "Failed to commitBlockList for file {0} to bucket {1} with error {2}",
                    this.key,
                    this.bucket,
                    response.body()
                );
                throw new ConnectException(message);
            }
        }
        catch (AzureFileExistsException e2) {
            throw e2;
        }
        catch (Exception e3) {
            throw new ConnectException("Failed to commit block list", (Throwable)e3);
        }
    }

    static Single<BlockBlobCommitBlockListResponse> commitBlockListWithoutMetadataValidation(
        BlockBlobURL blob,
        HttpPipeline pipeline,
        List<String> blockIds,
        ModifiedAccessConditions accessConditions
    ) {
        GeneratedStorageClient client = new GeneratedStorageClient(pipeline)
            .withUrl(blob.toURL().toString());
        return client.generatedBlockBlobs().commitBlockListWithRestResponseAsync(
            Context.NONE,
            new BlockLookupList().withLatest(blockIds),
            null,
            null,
            null,
            null,
            null,
            accessConditions
        );
    }

    private static boolean isBlobAlreadyExists(Throwable error) {
        if (error instanceof StorageException storageException) {
            return storageException.statusCode() == 412
                || storageException.statusCode() == 409
                && BLOB_ALREADY_EXISTS_ERROR.equals(storageException.errorCode());
        }
        if (error instanceof StorageErrorException storageErrorException) {
            int statusCode = storageErrorException.response().statusCode();
            String errorCode = storageErrorException.body() == null
                ? storageErrorException.response().headerValue("x-ms-error-code")
                : storageErrorException.body().code();
            return statusCode == 412
                || statusCode == 409
                && BLOB_ALREADY_EXISTS_ERROR.equals(StorageErrorCode.fromString(errorCode));
        }
        return false;
    }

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

    public OutputStream wrapForCompression() {
        if (this.compressionFilter == null) {
            this.compressionFilter = this.compressionType.wrapForOutput((OutputStream)((Object)this));
        }
        return this.compressionFilter;
    }

    private boolean isStatusCodeOK(RestResponse response) {
        return response.statusCode() >= 200 && response.statusCode() < 300;
    }

    public long getPos() throws IOException {
        return this.position;
    }

    public void setCommit() {
    }
}

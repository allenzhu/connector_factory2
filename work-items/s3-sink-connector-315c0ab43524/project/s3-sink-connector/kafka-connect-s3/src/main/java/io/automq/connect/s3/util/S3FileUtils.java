package io.automq.connect.s3.util;

import io.automq.connect.storage.common.util.StringUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.http.HttpStatusCode;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;

public class S3FileUtils {

    private final S3Client s3Client;

    private static final Logger log = LoggerFactory.getLogger(S3FileUtils.class);

    public S3FileUtils(S3Client s3Client) {
        this.s3Client = s3Client;
    }

    public boolean bucketExists(String bucketName) {
        if (StringUtils.isBlank(bucketName)) {
            return false;
        }
        try {
            s3Client.headBucket(HeadBucketRequest.builder().bucket(bucketName).build());
            return true;
        } catch (AwsServiceException ase) {
            // A redirect error or an AccessDenied exception means the bucket exists but it's not in
            // this region or we don't have permissions to it.
            if ((ase.statusCode() == HttpStatusCode.MOVED_PERMANENTLY)
                    || ase.statusCode() == HttpStatusCode.FORBIDDEN) {
                log.info(
                        "Bucket {} exists, but not in this region or we don't have permissions to"
                                + " it.",
                        bucketName);
                return true;
            }
            if (ase.statusCode() == HttpStatusCode.NOT_FOUND) {
                log.info("Bucket {} does not exist.", bucketName);
                return false;
            }
            throw ase;
        }
    }

    public boolean fileExists(String bucket, String key) {
        try {
            s3Client.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build());
            return true;
        } catch (NoSuchKeyException e) {
            log.debug("File {} does not exist in bucket {}", key, bucket);
            return false;
        }
    }
}

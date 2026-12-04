package io.automq.connect.s3.source;

import com.google.re2j.Matcher;
import com.google.re2j.Pattern;

import io.automq.connect.cloud.storage.source.SourceStorage;
import io.automq.connect.cloud.storage.source.StorageObject;
import io.automq.connect.cloud.storage.source.StorageObjectMetadata;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.util.MD5DigestUtils;
import io.automq.connect.cloud.storage.source.util.RegexListTopicMapper;
import io.automq.connect.s3.source.util.S3ProxyConfig;
import io.automq.connect.utils.Version;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.client.config.SdkAdvancedClientOption;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.core.retry.backoff.BackoffStrategy;
import software.amazon.awssdk.core.retry.backoff.FullJitterBackoffStrategy;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.http.apache.ProxyConfiguration;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class S3Storage implements SourceStorage {
    private static final Logger log = LoggerFactory.getLogger(S3Storage.class);
    private static final String VERSION_FORMAT = "APN/1.0 Confluent/1.0 KafkaS3Connector/%s";
    private static final String DEFAULT_URL_SCHEME = "https://";
    private final S3Client s3;
    private final S3SourceConnectorConfig config;
    private final String bucketName;
    private String continuationToken;
    private RegexListTopicMapper topicMapper;
    private static final String SINK_RECORD_REGEX_PATTERN =
        "^[\\w\\d\\D]+[\\/]?[\\w\\d]+[=\\/]+([\\w\\d])?[\\d\\w\\D]+[+][\\d]+[+][\\d]+[.]?(%s)+(\\.gz)?$";

    public S3Storage(S3SourceConnectorConfig config) {
        this.config = config;
        this.bucketName = config.bucketName();
        this.s3 = this.newS3Client();
        log.info("S3 client created.");
        this.continuationToken = null;
        if (config.mode() == StorageSourceConnectorConfig.Mode.GENERIC) {
            this.topicMapper = new RegexListTopicMapper((StorageSourceConnectorConfig) config);
        }
    }

    protected S3Storage(S3SourceConnectorConfig config, S3Client s3) {
        this.config = config;
        this.bucketName = config.bucketName();
        this.s3 = s3;
        this.continuationToken = null;
        if (config.mode() == StorageSourceConnectorConfig.Mode.GENERIC) {
            this.topicMapper = new RegexListTopicMapper((StorageSourceConnectorConfig) config);
        }
    }

    public boolean bucketExists() {
        try {
            this.s3.headBucket(
                (HeadBucketRequest)
                    HeadBucketRequest.builder().bucket(this.bucketName).build());
            return true;
        } catch (AwsServiceException ase) {
            if (ase.statusCode() == 301 || ase.statusCode() == 403) {
                log.info(
                    "Bucket {} exists, but not in this region or we don't have permissions to"
                        + " it.",
                    (Object) this.bucketName);
                return true;
            }
            if (ase.statusCode() == 404) {
                log.info("Bucket {} does not exist.", (Object) this.bucketName);
                return false;
            }
            throw ase;
        }
    }

    public boolean exists(String name) {
        try {
            HeadObjectRequest.Builder requestBuilder =
                HeadObjectRequest.builder().bucket(this.bucketName).key(name);
            this.addSsecHeaders(requestBuilder);
            this.s3.headObject((HeadObjectRequest) requestBuilder.build());
            return true;
        } catch (S3Exception e) {
            if (e.statusCode() == 404) {
                return false;
            }
            throw e;
        }
    }

    private void addSsecHeaders(HeadObjectRequest.Builder requestBuilder) {
        if (this.config.sseCustomerKey() != null) {
            requestBuilder.sseCustomerAlgorithm(ServerSideEncryption.AES256.name());
            requestBuilder.sseCustomerKey(this.config.sseCustomerKey());
            requestBuilder.sseCustomerKeyMD5(
                MD5DigestUtils.calculateBase64EncodedMd5(
                    (String) this.config.sseCustomerKey()));
            log.debug("SSE-C parameters added to request");
        }
    }

    private void addSsecHeaders(GetObjectRequest.Builder requestBuilder) {
        if (this.config.sseCustomerKey() != null) {
            requestBuilder.sseCustomerAlgorithm(ServerSideEncryption.AES256.name());
            requestBuilder.sseCustomerKey(this.config.sseCustomerKey());
            requestBuilder.sseCustomerKeyMD5(
                MD5DigestUtils.calculateBase64EncodedMd5(
                    (String) this.config.sseCustomerKey()));
            log.debug("SSE-C parameters added to request");
        }
    }

    public String getFirstObjectKey(String path) {
        return this.getNextObjectKey(path, null, this.config.getExtension());
    }

    public List<StorageObject> getListOfStorageObjects(String path) {
        log.debug("Implementation not added in S3 Storage class.");
        throw new UnsupportedOperationException("Implementation not added in S3 Storage class.");
    }

    public ListObjectsV2Response listUpToMaxObjects(
        String path, String startAfterThisFile, String fileSuffix, Integer maxObjects) {
        return this.s3.listObjectsV2(
            (ListObjectsV2Request)
                ListObjectsV2Request.builder()
                                    .bucket(this.bucketName)
                                    .startAfter(startAfterThisFile)
                                    .prefix(path)
                                    .delimiter(fileSuffix)
                                    .maxKeys(maxObjects)
                                    .build());
    }

    public String getNextObjectKey(String path, String startAfterThisFile, String fileSuffix) {
        ListObjectsV2Response result;
        log.trace(
            "Listing objects starting with path {} after file {} and having suffix {}",
            new Object[]{path, startAfterThisFile, fileSuffix});
        ListObjectsV2Response filterBySuffix =
            this.listUpToMaxObjects(path, startAfterThisFile, fileSuffix, 1);
        if (filterBySuffix.commonPrefixes().isEmpty()) {
            return "";
        }
        String previousFile = ((CommonPrefix) filterBySuffix.commonPrefixes().get(0)).prefix();
        filterBySuffix = this.filterInvalidFiles(filterBySuffix);
        if ((filterBySuffix = this.getValidFile(filterBySuffix, previousFile, path, fileSuffix))
            == null) {
            return "";
        }
        if (!filterBySuffix.commonPrefixes().isEmpty()) {
            List<String> prefixes = this.commonPrefixes(filterBySuffix);
            String fileNameWithoutExtension = this.getFirstObjectAlphabetically(prefixes);
            result =
                this.s3.listObjectsV2(
                    (ListObjectsV2Request)
                        ListObjectsV2Request.builder()
                                            .bucket(this.bucketName)
                                            .prefix(fileNameWithoutExtension)
                                            .delimiter(fileSuffix)
                                            .build());
            result = this.filterInvalidFiles(result);
        } else {
            result = filterBySuffix;
        }
        if (result.contents().isEmpty()) {
            return "";
        }
        return ((S3Object) result.contents().get(0)).key();
    }

    public List<String> getObjects(String path) {
        ArrayList<S3Object> objects = new ArrayList<>();
        ListObjectsV2Response files = this.listFiles(path, this.continuationToken);
        this.continuationToken = files.nextContinuationToken();
        objects.addAll(files.contents());
        return objects.stream().map(S3Object::key).collect(Collectors.toList());
    }

    public Map<Instant, List<StorageObjectMetadata>> getObjectMetadata(
        String path, long notBefore, long notAfter, AtomicReference<String> token) {
        ListObjectsV2Response files = this.listFiles(path, token.get());
        token.set(files.isTruncated() != false ? files.nextContinuationToken() : null);
        log.trace("{} files scanned in path {}", (Object) files.contents().size(), (Object) path);
        return files.contents().stream()
                    .filter(o -> o.lastModified().toEpochMilli() >= notBefore)
                    .filter(o -> o.lastModified().toEpochMilli() <= notAfter)
                    .filter(o -> o.size() > 0L)
                    .filter(o -> this.topicMapper == null || this.topicMapper.map(o.key()).isPresent())
                    .collect(
                        Collectors.toMap(
                            o -> o.lastModified(),
                            o ->
                                Collections.singletonList(
                                    new StorageObjectMetadata(
                                        o.key(),
                                        o.lastModified(),
                                        o.size(),
                                        o.lastModified())),
                            (existing, value) -> {
                                List<StorageObjectMetadata> another = existing;
                                if (another.size() == 1) {
                                    another = new ArrayList<>(existing);
                                }
                                another.addAll(value);
                                return another;
                            },
                            TreeMap::new));
    }

    public List<String> getPartitions() {
        return this.commonPrefixes(
            this.listFolders(this.config.getTopicsDir(), this.config.getDirectoryDelimiter()));
    }

    public StorageObject getStorageObject(String key) {
        try {
            GetObjectRequest.Builder requestBuilder =
                GetObjectRequest.builder().bucket(this.bucketName).key(key);
            this.addSsecHeaders(requestBuilder);
            return new S3StorageObject(
                (ResponseInputStream<GetObjectResponse>)
                    this.s3.getObject((GetObjectRequest) requestBuilder.build()),
                key);
        } catch (S3Exception e) {
            log.error("Exception faced trying to make getObject: {}", key, e);
            if (e.statusCode() != 404) {
                throw e;
            }
            return null;
        }
    }

    public Map<Instant, List<StorageObjectMetadata>> listObjectsFromRootDirectory(
        String path, long notBefore, long notAfter, AtomicReference<String> token) {
        ListObjectsV2Response files =
            this.listFilesInCurrentDirectory(
                path, this.config.getDirectoryDelimiter(), token.get());
        token.set(files.isTruncated() != false ? files.nextContinuationToken() : null);
        log.trace("{} files scanned in path {}", (Object) files.contents().size(), (Object) path);
        return files.contents().stream()
                    .filter(o -> o.lastModified().toEpochMilli() >= notBefore)
                    .filter(o -> o.lastModified().toEpochMilli() <= notAfter)
                    .filter(o -> o.size() > 0L)
                    .filter(o -> !o.key().endsWith(this.config.getDirectoryDelimiter()))
                    .filter(o -> this.topicMapper == null || this.topicMapper.map(o.key()).isPresent())
                    .collect(
                        Collectors.toMap(
                            o -> o.lastModified(),
                            o ->
                                Collections.singletonList(
                                    new StorageObjectMetadata(
                                        o.key(), o.lastModified())),
                            (existing, value) -> {
                                List<StorageObjectMetadata> another = existing;
                                if (another.size() == 1) {
                                    another = new ArrayList<>(existing);
                                }
                                another.addAll(value);
                                return another;
                            },
                            TreeMap::new));
    }

    public List<String> listFoldersGenericMode(String path, int depth) {
        AtomicReference<String> nextToken = new AtomicReference<String>();
        ArrayList<String> folders = new ArrayList<String>();
        do {
            ListObjectsV2Response objects;
            nextToken.set(
                (objects =
                    this.lsFoldersInGenericMode(
                        path,
                        this.config.getDirectoryDelimiter(),
                        (String) nextToken.get()))
                                                  .isTruncated()
                    != false
                    ? objects.nextContinuationToken()
                    : null);
            this.commonPrefixes(objects)
                .forEach(
                    prefix -> {
                        if (depth == 1) {
                            folders.add((String) prefix);
                        } else {
                            folders.addAll(this.listFolders((String) prefix, depth - 1));
                        }
                    });
        } while (nextToken.get() != null);
        return folders;
    }

    public List<String> listFolders(String path, int depth) {
        assert (depth > 0);
        ArrayList<String> folders = new ArrayList<String>();
        ListObjectsV2Response objects = this.listFolders(path, this.config.getDirectoryDelimiter());
        this.commonPrefixes(objects)
            .forEach(
                prefix -> {
                    if (depth == 1) {
                        folders.add((String) prefix);
                    } else {
                        folders.addAll(this.listFolders((String) prefix, depth - 1));
                    }
                });
        return folders;
    }

    private ListObjectsV2Response listFolders(String path, String delimiter) {
        log.trace(
            "Listing folders starting with path {} and delimited by {}",
            (Object) path,
            (Object) delimiter);
        try {
            return this.s3.listObjectsV2(
                (ListObjectsV2Request)
                    ListObjectsV2Request.builder()
                                        .bucket(this.bucketName)
                                        .prefix(path)
                                        .delimiter(delimiter)
                                        .build());
        } catch (Exception ex) {
            throw new ConnectException(
                String.format(
                    "Failed to list folders in S3 bucket %s with path %s and delimiter %s.",
                    this.bucketName, path, delimiter),
                (Throwable) ex);
        }
    }

    private ListObjectsV2Response lsFoldersInGenericMode(
        String path, String delimiter, String token) {
        log.trace(
            "Listing folders starting with path {} and delimited by {}",
            (Object) path,
            (Object) delimiter);
        try {
            return this.s3.listObjectsV2(
                (ListObjectsV2Request)
                    ListObjectsV2Request.builder()
                                        .bucket(this.bucketName)
                                        .prefix(path)
                                        .delimiter(delimiter)
                                        .continuationToken(token)
                                        .build());
        } catch (Exception ex) {
            throw new ConnectException(
                String.format(
                    "Failed to list folders in S3 bucket %s with path %s and delimiter %s.",
                    this.bucketName, path, delimiter),
                (Throwable) ex);
        }
    }

    private ListObjectsV2Response listFilesInCurrentDirectory(
        String path, String delimiter, String continuationToken) {
        log.trace(
            "Listing folders starting with path {} and delimited by {}",
            (Object) path,
            (Object) delimiter);
        try {
            return this.s3.listObjectsV2(
                (ListObjectsV2Request)
                    ListObjectsV2Request.builder()
                                        .bucket(this.bucketName)
                                        .prefix(path)
                                        .delimiter(delimiter)
                                        .continuationToken(continuationToken)
                                        .build());
        } catch (Exception ex) {
            throw new ConnectException(
                String.format(
                    "Failed to list folders in S3 bucket %s with path %s and delimiter %s.",
                    this.bucketName, path, delimiter),
                (Throwable) ex);
        }
    }

    public StorageObject open(String path) {
        GetObjectRequest.Builder requestBuilder =
            GetObjectRequest.builder().bucket(this.bucketName).key(path);
        this.addSsecHeaders(requestBuilder);
        log.trace(
            "Opening file stream to object {} in bucket {}",
            (Object) path,
            (Object) this.bucketName);
        return new S3StorageObject(
            (ResponseInputStream<GetObjectResponse>)
                this.s3.getObject((GetObjectRequest) requestBuilder.build()),
            path);
    }

    private List<String> commonPrefixes(ListObjectsV2Response files) {
        return files.commonPrefixes().stream()
                    .map(cp -> cp.prefix())
                    .collect(Collectors.toCollection(ArrayList::new));
    }

    private ListObjectsV2Response filterInvalidFiles(ListObjectsV2Response files) {
        List<String> prefixes = this.commonPrefixes(files);
        ArrayList<String> filesInResult = new ArrayList<String>(prefixes);
        files.contents().forEach(object -> filesInResult.add(object.key()));
        String patternFormat = String.format(SINK_RECORD_REGEX_PATTERN, this.config.getExtension());
        Pattern pattern = Pattern.compile((String) patternFormat);
        ArrayList<String> filesNotMatchingPattern = new ArrayList<>();
        ArrayList<S3Object> fileObjectsNotMatchingPattern = new ArrayList<>();
        filesInResult.forEach(
            file -> {
                Matcher matcher = pattern.matcher((CharSequence) file);
                if (!matcher.matches()) {
                    filesNotMatchingPattern.add(file);
                    files.contents()
                         .forEach(
                             object -> {
                                 if (object.key().equals(file)) {
                                     fileObjectsNotMatchingPattern.add(object);
                                 }
                             });
                }
            });
        List<String> validPrefixes =
            prefixes.stream()
                    .filter(prefix -> !filesNotMatchingPattern.contains(prefix))
                    .collect(Collectors.toList());
        List<S3Object> validObjects =
            files.contents().stream()
                 .filter(obj -> !fileObjectsNotMatchingPattern.contains(obj))
                 .collect(Collectors.toList());
        filesNotMatchingPattern.forEach(
            file -> log.debug("Removing " + file + " from common prefixes."));
        fileObjectsNotMatchingPattern.forEach(
            file -> log.debug("Removing " + file + " from object summary."));
        return (ListObjectsV2Response)
            files.toBuilder()
                 .commonPrefixes(
                     (Collection)
                         validPrefixes.stream()
                                      .map(
                                          prefix ->
                                              (CommonPrefix)
                                                  CommonPrefix.builder()
                                                              .prefix(prefix)
                                                              .build())
                                      .collect(Collectors.toList()))
                 .contents(validObjects)
                 .build();
    }

    private String getFirstObjectAlphabetically(List<String> commonPrefixes) {
        Collections.sort(commonPrefixes);
        return commonPrefixes.get(0);
    }

    private ListObjectsV2Response getValidFile(
        ListObjectsV2Response filterBySuffix,
        String previousFile,
        String path,
        String fileSuffix) {
        while (filterBySuffix.commonPrefixes().size() == 0) {
            filterBySuffix =
                this.s3.listObjectsV2(
                    (ListObjectsV2Request)
                        ListObjectsV2Request.builder()
                                            .startAfter(previousFile)
                                            .bucket(this.bucketName)
                                            .prefix(path)
                                            .delimiter(fileSuffix)
                                            .maxKeys(Integer.valueOf(1))
                                            .build());
            if (filterBySuffix.commonPrefixes().size() == 0) {
                return null;
            }
            previousFile = ((CommonPrefix) filterBySuffix.commonPrefixes().get(0)).prefix();
            filterBySuffix = this.filterInvalidFiles(filterBySuffix);
        }
        return filterBySuffix;
    }

    private ListObjectsV2Response listFiles(String path, String continuationToken) {
        log.trace(
            "Listing files with path {} and continuation token {}",
            (Object) path,
            (Object) continuationToken);
        try {
            return this.s3.listObjectsV2(
                (ListObjectsV2Request)
                    ListObjectsV2Request.builder()
                                        .bucket(this.bucketName)
                                        .prefix(path)
                                        .continuationToken(continuationToken)
                                        .build());
        } catch (Exception ex) {
            throw new ConnectException(
                String.format(
                    "Failed to list files in S3 bucket %s with path %s and continuation"
                        + " token %s.",
                    this.bucketName, path, continuationToken),
                (Throwable) ex);
        }
    }

    private ClientOverrideConfiguration newClientConfiguration() {
        String version = String.format(VERSION_FORMAT, Version.forClass(S3Storage.class));
        FullJitterBackoffStrategy fullJitterBackoffStrategy =
            FullJitterBackoffStrategy.builder()
                                     .baseDelay(Duration.ofMillis(this.config.retryBackoffMs()))
                                     .maxBackoffTime(
                                         Duration.ofMillis(
                                             S3SourceConnectorConfig.S3_RETRY_MAX_BACKOFF_TIME_MS))
                                     .build();
        ClientOverrideConfiguration.Builder configBuilder =
            ClientOverrideConfiguration.builder()
                                       .putAdvancedOption(SdkAdvancedClientOption.USER_AGENT_PREFIX, version)
                                       .retryPolicy(
                                           RetryPolicy.builder()
                                                      .numRetries(Integer.valueOf(this.config.partRetries()))
                                                      .backoffStrategy(
                                                          (BackoffStrategy) fullJitterBackoffStrategy)
                                                      .build());
        return (ClientOverrideConfiguration) configBuilder.build();
    }

    protected S3Client newS3Client() {
        log.info("Creating S3 client.");
        S3ClientBuilder builder =
            S3Client.builder()
                    .accelerate(Boolean.valueOf(this.config.wanModeEnabled()))
                    .forcePathStyle(Boolean.valueOf(this.config.pathStyleAccess()))
                    .credentialsProvider(this.config.credentialsProvider())
                    .overrideConfiguration(this.newClientConfiguration());
        ApacheHttpClient.Builder httpClientBuilder =
            ApacheHttpClient.builder()
                            .expectContinueEnabled(Boolean.valueOf(this.config.useExpectContinue()));
        log.debug("HTTP Expect-Continue enabled: {}", (Object) this.config.useExpectContinue());
        if (!this.config.proxyUrl().isEmpty()) {
            S3ProxyConfig proxyConfig = new S3ProxyConfig(this.config);
            ProxyConfiguration.Builder proxyConfigurationBuilder =
                ProxyConfiguration.builder()
                                  .endpoint(
                                      URI.create(
                                          proxyConfig.protocol().toLowerCase()
                                              + "://"
                                              + proxyConfig.host()
                                              + ":"
                                              + proxyConfig.port()));
            if (proxyConfig.username() != null && proxyConfig.password() != null) {
                proxyConfigurationBuilder
                                         .username(proxyConfig.username())
                                         .password(proxyConfig.password().value());
            }
            httpClientBuilder.proxyConfiguration(
                (ProxyConfiguration) proxyConfigurationBuilder.build());
        }
        builder.httpClient(httpClientBuilder.build());
        if (this.config.getStoreUrl() == null || this.config.getStoreUrl().isEmpty()) {
            builder.region(this.config.region());
        } else {
            URI endpoint = URI.create(this.config.getStoreUrl());
            if (endpoint.getScheme() == null) {
                endpoint = URI.create(DEFAULT_URL_SCHEME + this.config.getStoreUrl());
            }
            ((S3ClientBuilder) builder.endpointOverride(endpoint)).region(this.config.region());
        }
        return (S3Client) builder.build();
    }

    public static S3Storage createS3Storage(S3SourceConnectorConfig config) {
        return new S3Storage(config);
    }
}

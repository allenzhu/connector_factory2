package io.automq.connect.azure.blob.storage;

import com.google.common.annotations.VisibleForTesting;
import com.microsoft.azure.storage.blob.BlobURL;
import com.microsoft.azure.storage.blob.ContainerURL;
import com.microsoft.azure.storage.blob.ICredentials;
import com.microsoft.azure.storage.blob.PipelineOptions;
import com.microsoft.azure.storage.blob.ServiceURL;
import com.microsoft.azure.storage.blob.SharedKeyCredentials;
import com.microsoft.azure.storage.blob.StorageException;
import com.microsoft.azure.storage.blob.StorageURL;
import com.microsoft.azure.storage.blob.TelemetryOptions;
import com.microsoft.azure.storage.blob.models.BlobItem;
import com.microsoft.azure.storage.blob.models.StorageErrorCode;
import com.microsoft.rest.v2.RestException;
import com.microsoft.rest.v2.http.HttpClient;
import com.microsoft.rest.v2.http.HttpClientConfiguration;
import com.microsoft.rest.v2.http.HttpClientFactory;
import com.microsoft.rest.v2.http.HttpPipeline;
import com.microsoft.rest.v2.http.NettyClient;

import io.automq.connect.azure.blob.AzureBlobStorageSinkConnectorConfig;
import io.automq.connect.azure.storage.AzureStorage;
import io.automq.connect.azure.storage.format.parquet.ParquetFormat;
import io.confluent.connect.storage.common.util.StringUtils;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;

import org.apache.kafka.common.Configurable;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Constructor;
import java.net.MalformedURLException;
import java.net.URISyntaxException;
import java.net.URL;
import java.security.InvalidKeyException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class AzureBlobStorage extends AzureStorage<AzureBlobStorageSinkConnectorConfig, BlobItem> {
    private static final Logger log = LoggerFactory.getLogger(AzureBlobStorage.class);
    private final ServiceURL service;
    private final ContainerURL container;
    private final HttpClientFactory defaultHttpClientFactory = new NettyClient.Factory();
    private static final int CONTAINER_CREATION_TIMEOUT_SECONDS = 120;
    private final int containerCreationTimeoutSeconds;

    public AzureBlobStorage(
            AzureBlobStorageSinkConnectorConfig conf, String unusedHereForConvenienceClass)
            throws StorageException, InvalidKeyException, MalformedURLException {
        super(conf);
        try {
            ICredentials credentials = AzureBlobStorage.createCredentials(conf);
            HttpClientConfiguration configuration =
                    new HttpClientConfiguration(BlobStorageProxy.configureProxy(conf));
            HttpClient client = this.defaultHttpClientFactory.create(configuration);
            log.info(
                    "{} UserAgent: {}",
                    (Object) AzureBlobStorage.class.getSimpleName(),
                    (Object) conf.getUserAgent());
            TelemetryOptions telemetryOptions = new TelemetryOptions(conf.getUserAgent());
            HttpPipeline pipeline =
                    StorageURL.createPipeline(
                            credentials,
                            new PipelineOptions()
                                    .withClient(client)
                                    .withTelemetryOptions(telemetryOptions)
                                    .withRequestRetryOptions(conf.requestRetryOptions()));
            URL u = new URL(conf.storeUrl());
            this.service = new ServiceURL(u, pipeline);
            this.container = this.service.createContainerURL(conf.containerName());
            this.containerCreationTimeoutSeconds = 120;
            this.createContainerIfNotExists(this.container);
        } catch (MalformedURLException e) {
            log.error("Invalid URL for Azure Blob Storage", e);
            this.close();
            throw e;
        } catch (InvalidKeyException e) {
            log.error("Invalid account key for Azure Blob Storage", e);
            this.close();
            throw e;
        } catch (StorageException e) {
            log.error("Failed to create container for Azure Blob Storage", e);
            this.close();
            throw e;
        } catch (Exception e) {
            log.error("Failed to create container", e);
            this.close();
            throw e;
        }
    }

    @VisibleForTesting
    public AzureBlobStorage(
            AzureBlobStorageSinkConnectorConfig conf,
            ServiceURL service,
            ContainerURL container,
            int containerCreationTimeoutSeconds) {
        super(conf);
        this.service = service;
        this.container = container;
        this.containerCreationTimeoutSeconds = containerCreationTimeoutSeconds;
    }

    Future<Boolean> createContainerAsync(ContainerURL container) {
        return container
                .create()
                .timeout(
                        (long) this.containerCreationTimeoutSeconds,
                        TimeUnit.SECONDS,
                        Schedulers.io())
                .map(response -> true)
                .onErrorResumeNext(
                        error -> {
                            StorageException storageException;
                            if (error instanceof StorageException
                                    && (storageException = (StorageException) error).errorCode()
                                    != null
                                    && StorageErrorCode.CONTAINER_ALREADY_EXISTS.equals(
                                    storageException.errorCode())) {
                                return Single.just(false);
                            }
                            return Single.error(error);
                        })
                .subscribeOn(Schedulers.io())
                .toFuture();
    }

    Boolean createContainerIfNotExists(ContainerURL container) {
        Future<Boolean> future = this.createContainerAsync(container);
        try {
            return future.get(this.containerCreationTimeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            log.error(
                    "Container creation timed out after {} seconds",
                    this.containerCreationTimeoutSeconds,
                    e);
            this.close();
            throw new ConnectException(
                    String.format(
                            "Failed to create container: operation timed out after %d seconds",
                            this.containerCreationTimeoutSeconds),
                    (Throwable) e);
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            this.close();
            throw new ConnectException("Container creation was interrupted", (Throwable) e);
        } catch (ExecutionException e) {
            this.close();
            throw new ConnectException("Failed to create container", e.getCause());
        } catch (Exception e) {
            this.close();
            throw e;
        }
    }

    @Override
    public boolean exists(String name) {
        try {
            return StringUtils.isNotBlank(name)
                    && this.blobExists(this.container.createBlobURL(name));
        } catch (Exception e) {
            throw new ConnectException((Throwable) e);
        }
    }

    private boolean blobExists(BlobURL url) {
        return url.getProperties()
                .map(r -> true)
                .onErrorResumeNext(
                        e -> {
                            StorageException storageException;
                            if (e instanceof StorageException
                                    && (storageException = (StorageException) e).errorCode() != null
                                    && StorageErrorCode.BLOB_NOT_FOUND.equals(
                                    storageException.errorCode())) {
                                return Single.just(false);
                            }
                            return Single.error(e);
                        })
                .blockingGet();
    }

    @Override
    public String url() {
        return this.container.toURL().toString();
    }

    @Override
    public BlobStorageOutputStream create(String path, boolean overwrite) {
        if (!overwrite) {
            throw new UnsupportedOperationException(
                    "Creating a file without overwriting is not currently supported in Azure Blob"
                            + " Storage Connector");
        }
        if (StringUtils.isBlank(path)) {
            throw new IllegalArgumentException("Path can not be empty!");
        }
        Class fmtClass = ((AzureBlobStorageSinkConnectorConfig) this.conf).getClass("format.class");
        if (Objects.nonNull(fmtClass) && ParquetFormat.class.isAssignableFrom(fmtClass)) {
            return new BlobStorageParquetOutputStream(
                    path, (AzureBlobStorageSinkConnectorConfig) this.conf, this.container);
        }
        return new BlobStorageOutputStream(
                path, (AzureBlobStorageSinkConnectorConfig) this.conf, this.container);
    }

    @Override
    public void close() {
        this.defaultHttpClientFactory.close();
    }

    public boolean bucketExists() throws URISyntaxException {
        return this.container
                .getProperties()
                .map(r -> true)
                .onErrorResumeNext(
                        e -> {
                            RestException re;
                            if (e instanceof RestException
                                    && (re = (RestException) e).getMessage().contains("NotFound")) {
                                return Single.just(false);
                            }
                            return Single.error(e);
                        })
                .blockingGet();
    }

    private static ICredentials createCredentials(AzureBlobStorageSinkConnectorConfig conf)
            throws InvalidKeyException, ConnectException {
        String credentialsProviderClass = conf.providerClass();
        if (credentialsProviderClass != null) {
            return AzureBlobStorage.instantiateCredentialsProvider(
                    credentialsProviderClass, conf.rawSettings());
        }
        return AzureBlobStorage.createSharedKeyCredentials(conf);
    }

    private static ICredentials instantiateCredentialsProvider(
            String credentialsProviderClass, Map<String, String> rawSettings)
            throws ConnectException {
        try {
            log.info("Using credentials provider class: {}", (Object) credentialsProviderClass);
            String trimmedClass = credentialsProviderClass.trim();
            if (trimmedClass.isEmpty()) {
                throw new ConnectException("credentials.provider.class cannot be empty");
            }
            Class<?> clazz = Class.forName(trimmedClass);
            Constructor<?> constructor = clazz.getDeclaredConstructor(new Class[0]);
            Object credentialsProvider = constructor.newInstance(new Object[0]);
            ((Configurable) credentialsProvider).configure(rawSettings);
            log.info("Successfully configured credentials provider: {}", (Object) trimmedClass);
            return (ICredentials) credentialsProvider;
        } catch (ConnectException e) {
            throw e;
        } catch (Exception e) {
            log.error(
                    "Failed to configure credentials provider class: {}",
                    (Object) credentialsProviderClass,
                    (Object) e);
            throw new ConnectException(
                    "Failed to configure credentials provider class: " + credentialsProviderClass,
                    (Throwable) e);
        }
    }

    private static SharedKeyCredentials createSharedKeyCredentials(
            AzureBlobStorageSinkConnectorConfig conf) throws InvalidKeyException, ConnectException {
        log.info("Using SharedKeyCredentials with account name: {}", (Object) conf.accountName());
        return new SharedKeyCredentials(conf.accountName(), conf.accountKey().value());
    }
}

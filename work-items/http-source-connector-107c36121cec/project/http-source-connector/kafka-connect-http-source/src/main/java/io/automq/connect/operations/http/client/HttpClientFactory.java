package io.automq.connect.operations.http.client;

import io.automq.connect.utils.network.FilteringDnsResolver;

import org.apache.http.auth.AuthScope;
import org.apache.http.auth.Credentials;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.config.RegistryBuilder;
import org.apache.http.conn.DnsResolver;
import org.apache.http.conn.ssl.SSLConnectionSocketFactory;
import org.apache.http.conn.ssl.TrustSelfSignedStrategy;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.nio.client.CloseableHttpAsyncClient;
import org.apache.http.impl.nio.client.HttpAsyncClientBuilder;
import org.apache.http.impl.nio.client.HttpAsyncClients;
import org.apache.http.impl.nio.conn.PoolingNHttpClientConnectionManager;
import org.apache.http.impl.nio.reactor.DefaultConnectingIOReactor;
import org.apache.http.impl.nio.reactor.IOReactorConfig;
import org.apache.http.nio.conn.NHttpClientConnectionManager;
import org.apache.http.nio.conn.NoopIOSessionStrategy;
import org.apache.http.nio.conn.SchemeIOSessionStrategy;
import org.apache.http.nio.conn.ssl.SSLIOSessionStrategy;
import org.apache.http.nio.reactor.ConnectingIOReactor;
import org.apache.http.nio.reactor.IOReactorException;
import org.apache.http.ssl.SSLContextBuilder;
import org.apache.http.ssl.SSLContexts;
import org.apache.http.ssl.TrustStrategy;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.security.KeyManagementException;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.UnrecoverableKeyException;
import java.security.cert.CertificateException;
import java.util.concurrent.Executors;

import javax.net.ssl.SSLContext;

public class HttpClientFactory {
    private static final Logger log = LoggerFactory.getLogger(HttpClientFactory.class);
    private final HttpClientConfig configs;

    public HttpClientFactory(HttpClientConfig httpClientConfigs) {
        this.configs = httpClientConfigs;
    }

    public CloseableHttpAsyncClient createClient() {
        HttpAsyncClientBuilder builder = HttpAsyncClients.custom();
        this.configureConnectionManager(builder);
        this.configureProxy(builder);
        return builder.build();
    }

    protected void configureConnectionManager(HttpAsyncClientBuilder builder) {
        try {
            builder.setConnectionManager(
                    (NHttpClientConnectionManager)
                            new PoolingNHttpClientConnectionManager(
                                    (ConnectingIOReactor)
                                            new DefaultConnectingIOReactor(
                                                    IOReactorConfig.DEFAULT,
                                                    Executors.defaultThreadFactory()),
                                    null,
                                    RegistryBuilder.<SchemeIOSessionStrategy>create()
                                            .register("http", NoopIOSessionStrategy.INSTANCE)
                                            .register("https", this.createSslSessionStrategy())
                                            .build(),
                                    (DnsResolver)
                                            new FilteringDnsResolver(
                                                    this.configs.disallowLocalIps(),
                                                    this.configs.disallowPrivateIps(),
                                                    this.configs.disallowClassEIps(),
                                                    this.configs.disallowedCidrRanges(),
                                                    this.configs.allowedCidrRanges())));
        } catch (IOReactorException e) {
            throw new IllegalStateException(e);
        }
    }

    protected SSLIOSessionStrategy createSslSessionStrategy() {
        if (this.configs.isSslEnabled()) {
            log.info("Configuring SSL for this connection");
            try {
                SSLContextBuilder sslContextBuilder = SSLContexts.custom();
                if (this.configs.isKeystoreConfigured()) {
                    sslContextBuilder
                            .setKeyStoreType(this.configs.keystoreType())
                            .loadKeyMaterial(
                                    new File(this.configs.keystoreLocation()),
                                    this.configs.keystorePassword().value().toCharArray(),
                                    this.configs.keyPassword().value().toCharArray());
                }
                if (this.configs.isTruststoreConfigured()) {
                    sslContextBuilder.loadTrustMaterial(
                            new File(this.configs.truststoreLocation()),
                            this.configs.truststorePassword().value().toCharArray(),
                            (TrustStrategy) new TrustSelfSignedStrategy());
                }
                SSLContext context = sslContextBuilder.build();
                return new SSLIOSessionStrategy(
                        context,
                        new String[] {this.configs.sslProtocol()},
                        null,
                        SSLIOSessionStrategy.getDefaultHostnameVerifier());
            } catch (IOException e) {
                log.error("IOException configuring SSL", (Throwable) e);
                throw new ConnectException("IOException configuring SSL", (Throwable) e);
            } catch (CertificateException e) {
                log.error("Certificate Exception configuring SSL", (Throwable) e);
                throw new ConnectException("Certificate Exception configuring SSL", (Throwable) e);
            } catch (NoSuchAlgorithmException e) {
                log.error("NoSuchAlgorithm Exception configuring SSL", (Throwable) e);
                throw new ConnectException(
                        "NoSuchAlgorithm Exception configuring SSL", (Throwable) e);
            } catch (UnrecoverableKeyException e) {
                log.error("Unrecoverable Key Exception configuring SSL", (Throwable) e);
                throw new ConnectException(
                        "Unrecoverable Key Exception configuring SSL", (Throwable) e);
            } catch (KeyStoreException e) {
                log.error("KeyStore Exception configuring SSL", (Throwable) e);
                throw new ConnectException("KeyStore Exception configuring SSL", (Throwable) e);
            } catch (KeyManagementException e) {
                log.error("KeyManagement Exception configuring SSL", (Throwable) e);
                throw new ConnectException(
                        "KeyManagement Exception configuring SSL", (Throwable) e);
            }
        }
        return new SSLIOSessionStrategy(
                SSLContexts.createDefault(),
                SSLConnectionSocketFactory.getDefaultHostnameVerifier());
    }

    protected void configureProxy(HttpAsyncClientBuilder builder) {
        if (this.configs.proxyHost() != null) {
            log.info("Establishing proxy credentials for this connection");
            BasicCredentialsProvider credsProvider = new BasicCredentialsProvider();
            credsProvider.setCredentials(
                    new AuthScope(this.configs.proxyHost(), this.configs.proxyPort()),
                    (Credentials)
                            new UsernamePasswordCredentials(
                                    this.configs.proxyUser(),
                                    this.configs.proxyPassword().value()));
            builder.setDefaultCredentialsProvider((CredentialsProvider) credsProvider).build();
        }
    }
}

package io.automq.connect.http.writer;

import io.automq.connect.http.config.HttpSinkConfig;
import io.automq.connect.utils.network.FilteringDnsResolver;

import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.Credentials;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.config.RegistryBuilder;
import org.apache.http.conn.HttpClientConnectionManager;
import org.apache.http.conn.socket.ConnectionSocketFactory;
import org.apache.http.conn.socket.PlainConnectionSocketFactory;
import org.apache.http.conn.ssl.NoopHostnameVerifier;
import org.apache.http.conn.ssl.SSLConnectionSocketFactory;
import org.apache.http.conn.ssl.TrustSelfSignedStrategy;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.apache.http.ssl.SSLContextBuilder;
import org.apache.http.ssl.SSLContexts;
import org.apache.http.ssl.TrustStrategy;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.security.KeyManagementException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.UnrecoverableKeyException;
import java.security.cert.CertificateException;
import java.util.Map;

import javax.net.ssl.HostnameVerifier;

public class HttpClientFactory {
    private static final Logger log = LoggerFactory.getLogger(HttpClientFactory.class);
    private final HttpSinkConfig config;

    public HttpClientFactory(HttpSinkConfig config) {
        this.config = config;
    }

    public CloseableHttpClient createClient() {
        HttpClientBuilder builder = HttpClients.custom();
        this.configureProxyAuth(builder);
        return builder.setConnectionManager(this.createConnectionManager())
                .setDefaultRequestConfig(this.createRequestConfig())
                .build();
    }

    private HttpClientConnectionManager createConnectionManager() {
        org.apache.http.config.Registry<ConnectionSocketFactory> registry =
                RegistryBuilder.<ConnectionSocketFactory>create()
                        .register("http", PlainConnectionSocketFactory.getSocketFactory())
                        .register("https", this.createSslSocketFactory())
                        .build();
        return new PoolingHttpClientConnectionManager(
                registry,
                new FilteringDnsResolver(
                        this.config.disallowLocalIps(),
                        this.config.disallowPrivateIps(),
                        this.config.disallowClassEIps(),
                        this.config.disallowCidrRanges(),
                        this.config.allowCidrRanges()));
    }

    private RequestConfig createRequestConfig() {
        RequestConfig.Builder builder =
                RequestConfig.custom()
                        .setConnectTimeout(this.config.getConnectTimeoutMs())
                        .setSocketTimeout(this.config.getRequestTimeoutMs());
        this.configureProxy(builder);
        return builder.build();
    }

    private void configureProxy(RequestConfig.Builder requestConfigBuilder) {
        if (this.config.isProxyEnabled()) {
            log.info(
                    "Establishing proxy host:port {}:{} for Http {}",
                    new Object[]{
                            this.config.getProxyHost(),
                            this.config.getProxyPort(),
                            this.config.getRequestMethod()
                    });
            HttpHost proxy = new HttpHost(this.config.getProxyHost(), this.config.getProxyPort());
            requestConfigBuilder.setProxy(proxy);
        }
    }

    private SSLConnectionSocketFactory createSslSocketFactory() {
        if (this.config.sslEnabled()) {
            log.info("Configuring SSL for this connection");
            try {
                Map<String, Object> sslConfigs = this.config.sslConfigs();
                SSLContextBuilder contextBuilder =
                        SSLContexts.custom()
                                .setKeyStoreType(sslConfigs.get("ssl.keystore.type").toString());
                this.addTrustMaterial(contextBuilder);
                this.addKeystoreContext(contextBuilder);
                String supportedProtocols = sslConfigs.get("ssl.protocol").toString();
                return new SSLConnectionSocketFactory(
                        contextBuilder.build(),
                        new String[]{supportedProtocols},
                        null,
                        this.getHostnameVerifier());
            } catch (IOException e) {
                throw new ConnectException("IOException configuring SSL", (Throwable) e);
            } catch (CertificateException e) {
                throw new ConnectException("Certificate Exception configuring SSL", (Throwable) e);
            } catch (NoSuchAlgorithmException e) {
                throw new ConnectException(
                        "NoSuchAlgorithm Exception configuring SSL", (Throwable) e);
            } catch (UnrecoverableKeyException e) {
                throw new ConnectException(
                        "Unrecoverable Key Exception configuring SSL", (Throwable) e);
            } catch (KeyStoreException e) {
                throw new ConnectException("KeyStore Exception configuring SSL", (Throwable) e);
            } catch (KeyManagementException e) {
                throw new ConnectException(
                        "KeyManagement Exception configuring SSL", (Throwable) e);
            }
        }
        return new SSLConnectionSocketFactory(
                SSLContexts.createDefault(),
                SSLConnectionSocketFactory.getDefaultHostnameVerifier());
    }

    private HostnameVerifier getHostnameVerifier() {
        return this.config
                .sslConfigs()
                .get("ssl.endpoint.identification.algorithm")
                .toString()
                .isEmpty()
                ? NoopHostnameVerifier.INSTANCE
                : SSLConnectionSocketFactory.getDefaultHostnameVerifier();
    }

    private void addTrustMaterial(SSLContextBuilder contextBuilder)
            throws NoSuchAlgorithmException, KeyStoreException, CertificateException, IOException {
        String location = (String) this.config.sslConfigs().get("ssl.truststore.location");
        Password password = this.config.getPassword("https.ssl.truststore.password");
        if (!StringUtils.isBlank((String) location) && password != null) {
            contextBuilder.loadTrustMaterial(
                    new File(location),
                    password.value().toCharArray(),
                    (TrustStrategy) new TrustSelfSignedStrategy());
        } else {
            contextBuilder.loadTrustMaterial((KeyStore) null, null);
        }
    }

    private void addKeystoreContext(SSLContextBuilder contextBuilder)
            throws IOException,
            CertificateException,
            NoSuchAlgorithmException,
            UnrecoverableKeyException,
            KeyStoreException {
        Object keystoreLocationConfig = this.config.sslConfigs().get("ssl.keystore.location");
        Password keystorePassword = this.config.getPassword("https.ssl.keystore.password");
        Password keyPassword = this.config.getPassword("https.ssl.key.password");
        if (keystoreLocationConfig != null && keystorePassword != null && keyPassword != null) {
            contextBuilder.loadKeyMaterial(
                    new File(keystoreLocationConfig.toString()),
                    keystorePassword.value().toCharArray(),
                    keyPassword.value().toCharArray());
        }
    }

    private void configureProxyAuth(HttpClientBuilder builder) {
        if (this.config.isProxyEnabled()
                && !StringUtils.isBlank((String) this.config.getProxyUser())) {
            log.info("Establishing proxy credentials for this connection");
            BasicCredentialsProvider credsProvider = new BasicCredentialsProvider();
            credsProvider.setCredentials(
                    new AuthScope(this.config.getProxyHost(), this.config.getProxyPort()),
                    (Credentials)
                            new UsernamePasswordCredentials(
                                    this.config.getProxyUser(),
                                    this.config.getProxyPassword().value()));
            builder.setDefaultCredentialsProvider((CredentialsProvider) credsProvider);
        }
    }
}

package io.automq.connect.azure.blob.storage;

import io.automq.connect.azure.blob.AzureBlobStorageSinkConnectorConfig;
import io.confluent.connect.storage.common.util.StringUtils;

import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.Authenticator;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.URI;
import java.net.URISyntaxException;
import java.text.MessageFormat;

public class BlobStorageProxy {
    private static final int DEFAULT_PROXY_PORT = 8080;
    private static final Logger log = LoggerFactory.getLogger(BlobStorageProxy.class);

    public static Proxy configureProxy(AzureBlobStorageSinkConnectorConfig conf) {
        String proxyUrl = conf.proxyUrl();
        Proxy proxy = null;
        if (StringUtils.isNotBlank(proxyUrl)) {
            try {
                URI proxyUri = new URI(proxyUrl);
                String host = proxyUri.getHost();
                Integer port = proxyUri.getPort() != -1 ? proxyUri.getPort() : 8080;
                proxy = new Proxy(Proxy.Type.HTTP, new InetSocketAddress(host, (int) port));
                log.debug(
                        "Proxy configured with host {} and port {}", (Object) host, (Object) port);
                final String proxyUsername = conf.proxyUser();
                final Password proxyPassword = conf.proxyPassword();
                if (StringUtils.isNotBlank(proxyUsername)
                        && StringUtils.isNotBlank(proxyPassword.value())) {
                    log.debug(
                            "The process configure an authenticator for proxy with username {}",
                            (Object) proxyUsername);
                    Authenticator.setDefault(
                            new Authenticator() {

                                @Override
                                protected PasswordAuthentication getPasswordAuthentication() {
                                    if (this.getRequestorType()
                                            == Authenticator.RequestorType.PROXY) {
                                        return new PasswordAuthentication(
                                                proxyUsername, proxyPassword.value().toCharArray());
                                    }
                                    return super.getPasswordAuthentication();
                                }
                            });
                }
            } catch (URISyntaxException e) {
                throw new ConnectException(
                        MessageFormat.format("Invalid URI {} at proxy configuration", proxyUrl),
                        (Throwable) e);
            }
        }
        return proxy;
    }
}

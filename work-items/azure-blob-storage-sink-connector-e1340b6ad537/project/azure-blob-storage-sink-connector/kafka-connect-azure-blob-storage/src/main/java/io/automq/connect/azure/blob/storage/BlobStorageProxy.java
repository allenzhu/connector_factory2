package io.automq.connect.azure.blob.storage;

import io.automq.connect.azure.blob.AzureBlobStorageSinkConnectorConfig;
import io.automq.connect.util.StringUtils;
import java.net.Authenticator;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.Authenticator.RequestorType;
import java.net.Proxy.Type;
import java.text.MessageFormat;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
                proxy = new Proxy(Type.HTTP, new InetSocketAddress(host, port));
                log.debug("Proxy configured with host {} and port {}", host, port);
                final String proxyUsername = conf.proxyUser();
                final Password proxyPassword = conf.proxyPassword();
                if (StringUtils.isNotBlank(proxyUsername) && StringUtils.isNotBlank(proxyPassword.value())) {
                    log.debug("The process configure an authenticator for proxy with username {}", proxyUsername);
                    Authenticator.setDefault(
                        new Authenticator() {
                            @Override
                            protected PasswordAuthentication getPasswordAuthentication() {
                                return this.getRequestorType() == RequestorType.PROXY
                                    ? new PasswordAuthentication(proxyUsername, proxyPassword.value().toCharArray())
                                    : super.getPasswordAuthentication();
                            }
                        }
                    );
                }
            } catch (URISyntaxException e) {
                throw new ConnectException(MessageFormat.format("Invalid URI {} at proxy configuration", proxyUrl), e);
            }
        }

        return proxy;
    }
}

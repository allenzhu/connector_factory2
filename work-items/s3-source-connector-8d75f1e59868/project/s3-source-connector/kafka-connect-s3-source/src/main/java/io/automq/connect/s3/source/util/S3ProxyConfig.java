package io.automq.connect.s3.source.util;

import io.automq.connect.s3.source.S3SourceConnectorConfig;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.MalformedURLException;
import java.net.URL;

public class S3ProxyConfig {
    private static final Logger log = LoggerFactory.getLogger(S3ProxyConfig.class);
    private final int port;
    private final String host;
    private final String username;
    private final Password password;

    public S3ProxyConfig(S3SourceConnectorConfig config) {
        URL url;
        try {
            url = new URL(config.proxyUrl());
        } catch (MalformedURLException e) {
            throw new ConfigException("Invalid value provided for configuration s3.proxy.url");
        }
        this.host = url.getHost();
        this.port = url.getPort();
        if (config.isProxyAuthConfigured()) {
            this.username = config.proxyUser();
            this.password = config.proxyPassword();
        } else {
            this.username = S3ProxyConfig.extractUser(url.getUserInfo());
            this.password = S3ProxyConfig.extractPassword(url.getUserInfo());
        }
        log.debug("Using proxy config {}", (Object) this);
    }

    private static String extractUser(String userInfo) {
        return StringUtils.isBlank((CharSequence) userInfo) ? null : userInfo.split(":")[0];
    }

    private static Password extractPassword(String userInfo) {
        if (StringUtils.isBlank((CharSequence) userInfo)) {
            return null;
        }
        String[] parts = userInfo.split(":", 2);
        return parts.length == 2 ? new Password(parts[1]) : null;
    }

    public String protocol() {
        return "http";
    }

    public String host() {
        return this.host;
    }

    public int port() {
        return this.port;
    }

    public String username() {
        return this.username;
    }

    public Password password() {
        return this.password;
    }

    public String toString() {
        return "S3ProxyConfig{protocol=http, host='"
            + this.host
            + '\''
            + ", port="
            + this.port
            + ", user='*****************', pass='*****************'"
            + '}';
    }
}

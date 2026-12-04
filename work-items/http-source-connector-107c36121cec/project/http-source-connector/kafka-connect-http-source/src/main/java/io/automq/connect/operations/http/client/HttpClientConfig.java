package io.automq.connect.operations.http.client;

import org.apache.kafka.common.config.types.Password;

import java.util.List;

public interface HttpClientConfig {
    public boolean isSslEnabled();

    public boolean disallowLocalIps();

    public boolean disallowPrivateIps();

    public boolean disallowClassEIps();

    public List<String> disallowedCidrRanges();

    public List<String> allowedCidrRanges();

    public String keystoreType();

    public String keystoreLocation();

    public String truststoreLocation();

    public boolean isKeystoreConfigured();

    public boolean isTruststoreConfigured();

    public Password keyPassword();

    public Password keystorePassword();

    public Password truststorePassword();

    public String sslProtocol();

    public String proxyHost();

    public int proxyPort();

    public String proxyUser();

    public Password proxyPassword();
}

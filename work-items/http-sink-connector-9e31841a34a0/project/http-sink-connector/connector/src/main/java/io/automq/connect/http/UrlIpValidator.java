package io.automq.connect.http;

import io.automq.connect.utils.network.FilteringDnsResolver;
import io.automq.connect.utils.validators.all.ConfigValidation;
import io.automq.connect.utils.validators.all.ConfigValidationResult;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.MalformedURLException;
import java.net.URL;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;

public class UrlIpValidator implements ConfigValidation.ConfigValidator {
    private static final Logger log = LoggerFactory.getLogger(UrlIpValidator.class);
    private final String fieldKey;

    public UrlIpValidator(String fieldKey) {
        this.fieldKey = fieldKey;
    }

    public void ensureValid(Map<String, Object> parsedConfig, ConfigValidationResult result) {
        Boolean disallowLocalIpsValue = (Boolean) parsedConfig.get("connection.disallow.local.ips");
        boolean disallowLocalIps = disallowLocalIpsValue != null ? disallowLocalIpsValue : false;
        Boolean disallowPrivateIpsValue =
                (Boolean) parsedConfig.get("connection.disallow.private.ips");
        boolean disallowPrivateIps =
                disallowPrivateIpsValue != null ? disallowPrivateIpsValue : false;
        Boolean disallowClassEIpsValue =
                (Boolean) parsedConfig.get("connection.disallow.class.e.ips");
        boolean disallowClassEIps = disallowClassEIpsValue != null ? disallowClassEIpsValue : false;
        List disallowCidrRanges = (List) parsedConfig.get("connection.disallow.cidr.ranges");
        List allowCidrRanges = (List) parsedConfig.get("connection.allow.cidr.ranges");
        String url = (String) parsedConfig.get(this.fieldKey);
        if (disallowLocalIps || disallowPrivateIps || disallowClassEIps) {
            FilteringDnsResolver filteringDnsResolver =
                    new FilteringDnsResolver(
                            disallowLocalIps,
                            disallowPrivateIps,
                            disallowClassEIps,
                            disallowCidrRanges,
                            allowCidrRanges);
            try {
                String host = new URL(url).getHost();
                filteringDnsResolver.resolve(host);
            } catch (MalformedURLException | UnknownHostException e) {
                log.debug("Could not resolve host for url " + url + ", delaying validation");
            } catch (ConnectException e) {
                result.recordError(e.getMessage(), this.fieldKey);
            }
        }
    }
}

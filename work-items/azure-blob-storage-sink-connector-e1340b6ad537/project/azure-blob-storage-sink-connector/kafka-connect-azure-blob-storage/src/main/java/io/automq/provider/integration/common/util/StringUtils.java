package io.automq.provider.integration.common.util;

import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

public final class StringUtils {
    private static final Pattern RESOURCE_IDENTIFIER_PATTERN =
            Pattern.compile("crn://confluent\\.cloud/organization=([^/]+)/environment=([^/]+)/.*");

    private StringUtils() {
    }

    public static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }

    public static ResourceComponents parseResourceIdentifier(String resourceIdentifier) {
        if (isBlank(resourceIdentifier)) {
            throw new IllegalArgumentException("Resource identifier cannot be null or empty");
        }
        Matcher matcher = RESOURCE_IDENTIFIER_PATTERN.matcher(resourceIdentifier);
        if (!matcher.matches()) {
            throw new IllegalArgumentException(
                    "Invalid resource identifier format: " + resourceIdentifier);
        }
        return new ResourceComponents(matcher.group(1), matcher.group(2));
    }

    public static String createAudienceFromResourceIdentifier(
            String organizationId, String environmentId, String providerIntegrationId) {
        if (isBlank(organizationId)) {
            throw new IllegalArgumentException("Organization ID cannot be null or blank");
        }
        if (isBlank(environmentId)) {
            throw new IllegalArgumentException("Environment ID cannot be null or blank");
        }
        if (isBlank(providerIntegrationId)) {
            throw new IllegalArgumentException("Provider integration ID cannot be null or blank");
        }
        return computeHmacSha256(organizationId + ":" + environmentId, providerIntegrationId);
    }

    private static String computeHmacSha256(String data, String key) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] hmacBytes = mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(hmacBytes.length * 2);
            for (byte value : hmacBytes) {
                hex.append(String.format("%02x", value & 0xff));
            }
            return hex.toString();
        } catch (InvalidKeyException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256", e);
        }
    }

    public static final class ResourceComponents {
        private final String organizationId;
        private final String environmentId;

        public ResourceComponents(String organizationId, String environmentId) {
            this.organizationId = organizationId;
            this.environmentId = environmentId;
        }

        public String getOrganizationId() {
            return organizationId;
        }

        public String getEnvironmentId() {
            return environmentId;
        }
    }
}

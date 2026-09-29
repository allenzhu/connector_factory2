package io.automq.provider.integration.common.client;

import io.automq.provider.integration.common.exception.CredentialsProviderException;
import io.automq.provider.integration.common.exception.MiddlewareCredentialsProviderException;
import io.automq.provider.integration.common.util.StringUtils;
import io.kubernetes.client.openapi.ApiClient;
import io.kubernetes.client.openapi.ApiException;
import io.kubernetes.client.openapi.Configuration;
import io.kubernetes.client.openapi.apis.CoreV1Api;
import io.kubernetes.client.openapi.models.AuthenticationV1TokenRequest;
import io.kubernetes.client.openapi.models.V1TokenRequestSpec;
import io.kubernetes.client.util.Config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;

public class KubernetesTokenClient {
    private static final Logger logger = LoggerFactory.getLogger(KubernetesTokenClient.class);

    protected CoreV1Api k8sApi;

    public void initialize() throws IOException {
        ApiClient client = Config.fromCluster();
        Configuration.setDefaultApiClient(client);
        k8sApi = new CoreV1Api();
    }

    public void initializeK8sClient() {
        try {
            logger.debug("Initializing Kubernetes client for TokenRequest API");
            initialize();
            logger.info("Successfully initialized Kubernetes client for TokenRequest API");
        } catch (Exception e) {
            logger.error("Failed to initialize Kubernetes client", e);
            throw new MiddlewareCredentialsProviderException(
                    "Failed to initialize Kubernetes client - ensure running in a Kubernetes"
                            + " cluster",
                    e);
        }
    }

    public String createToken(
            String serviceAccountName, String namespace, long expirationSeconds, String audience) {
        try {
            V1TokenRequestSpec spec =
                    new V1TokenRequestSpec()
                            .expirationSeconds(expirationSeconds)
                            .audiences(Collections.singletonList(audience));
            AuthenticationV1TokenRequest request = new AuthenticationV1TokenRequest().spec(spec);
            AuthenticationV1TokenRequest response =
                    k8sApi.createNamespacedServiceAccountToken(
                            serviceAccountName, namespace, request, null, null, null, null);
            String token =
                    response != null && response.getStatus() != null
                            ? response.getStatus().getToken()
                            : null;
            if (StringUtils.isBlank(token)) {
                throw new MiddlewareCredentialsProviderException(
                        "TokenRequest API returned an empty token");
            }
            return token.trim();
        } catch (ApiException e) {
            String context =
                    String.format(
                            "HTTP %d | serviceAccount=%s, namespace=%s",
                            e.getCode(), serviceAccountName, namespace);
            throw new CredentialsProviderException(
                    "Failed to generate Kubernetes service account token: " + context, e);
        } catch (CredentialsProviderException e) {
            throw e;
        } catch (Exception e) {
            throw new CredentialsProviderException(
                    "Unexpected error generating Kubernetes service account token", e);
        }
    }

    public String createTokenWithAudience(
            String serviceAccountName,
            String namespace,
            long expirationSeconds,
            String resourceIdentifier,
            String providerIntegrationId)
            throws IOException {
        return createToken(
                serviceAccountName,
                namespace,
                expirationSeconds,
                computeAudience(resourceIdentifier, providerIntegrationId));
    }

    public String computeAudience(String resourceIdentifier, String providerIntegrationId) {
        try {
            StringUtils.ResourceComponents components =
                    StringUtils.parseResourceIdentifier(resourceIdentifier);
            return StringUtils.createAudienceFromResourceIdentifier(
                    components.getOrganizationId(),
                    components.getEnvironmentId(),
                    providerIntegrationId);
        } catch (IllegalArgumentException e) {
            throw new MiddlewareCredentialsProviderException(
                    "Failed to parse resource identifier or compute audience", e);
        }
    }
}

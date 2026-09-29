package io.automq.provider.integration.azure;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.TokenRequestContext;

import io.automq.provider.integration.common.CredentialProviderConfig;
import io.automq.provider.integration.common.client.KubernetesTokenClient;
import io.automq.provider.integration.common.exception.CredentialsProviderException;
import io.automq.provider.integration.common.exception.MiddlewareCredentialsProviderException;
import io.automq.provider.integration.common.exception.RetryableMiddlewareException;
import io.automq.provider.integration.common.exception.UserCredentialsProviderException;
import io.automq.provider.integration.common.util.ProviderValidationUtils;
import io.automq.provider.integration.common.util.RetryUtils;
import io.automq.provider.integration.common.util.StringUtils;

import org.apache.kafka.common.Configurable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import reactor.core.publisher.Mono;

import java.io.Closeable;
import java.io.IOException;
import java.time.OffsetDateTime;
import java.util.Map;

public class AzureCredentialsProvider implements Configurable, TokenCredential, Closeable {
    private static final Logger logger = LoggerFactory.getLogger(AzureCredentialsProvider.class);
    private static final int HTTP_TIMEOUT_MILLIS = 5_000;
    private static final long EXPIRATION_THRESHOLD_SECONDS = 300L;

    private volatile AccessToken accessToken;
    private String middlewareAppClientId;
    private String customerTenantId;
    private String scope;
    private int maxRetries;
    private int retryDelayMillis;
    private String k8sNamespace;
    private String k8sServiceAccountName;
    private long k8sTokenExpirationSeconds;
    private String resourceIdentifier;
    private String providerIntegrationId;
    private KubernetesTokenClient k8sTokenClient;
    private AzureTokenClient azureTokenClient;

    public AzureCredentialsProvider() {
    }

    protected AzureCredentialsProvider(KubernetesTokenClient k8sTokenClient) {
        this.k8sTokenClient = k8sTokenClient;
        this.azureTokenClient = new AzureTokenClient(HTTP_TIMEOUT_MILLIS);
    }

    private AzureCredentialsProvider(Builder builder) {
        setMiddlewareAppClientId(builder.clientId);
        setCustomerTenantId(builder.tenantId);
        setMaxRetries(builder.maxRetries);
        setRetryDelayMillis(builder.retryDelayMillis);
        setScope(builder.scope);
        setK8sNamespace(builder.k8sNamespace);
        setK8sServiceAccountName(builder.k8sServiceAccountName);
        setK8sTokenExpirationSeconds(builder.k8sTokenExpirationSeconds);
        k8sTokenClient = new KubernetesTokenClient();
        azureTokenClient = new AzureTokenClient(HTTP_TIMEOUT_MILLIS);
        k8sTokenClient.initializeK8sClient();
    }

    @Override
    public void configure(Map<String, ?> configs) {
        AzureCredentialsProviderConfig config = new AzureCredentialsProviderConfig(configs);
        setMiddlewareAppClientId(
                config.getString(AzureCredentialsProviderConfig.AZURE_MT_APP_CLIENT_ID));
        setCustomerTenantId(
                config.getString(AzureCredentialsProviderConfig.CUSTOMER_AZURE_TENANT_ID_CONFIG));
        setMaxRetries(
                config.getInt(CredentialProviderConfig.PROVIDER_INTEGRATION_MAX_RETRIES_CONFIG));
        setRetryDelayMillis(
                config.getInt(CredentialProviderConfig.PROVIDER_INTEGRATION_RETRY_DELAY_CONFIG));
        setScope(config.getString(AzureCredentialsProviderConfig.AZURE_TOKEN_SCOPE_CONFIG));
        setK8sNamespace(config.getString(CredentialProviderConfig.K8S_NAMESPACE_CONFIG));
        setK8sServiceAccountName(
                config.getString(CredentialProviderConfig.K8S_SERVICE_ACCOUNT_NAME_CONFIG));
        setK8sTokenExpirationSeconds(
                config.getLong(CredentialProviderConfig.K8S_TOKEN_EXPIRATION_SECONDS_CONFIG));
        setResourceIdentifier(config.getString(CredentialProviderConfig.RESOURCE_CRN_CONFIG));
        setProviderIntegrationId(
                config.getString(CredentialProviderConfig.PROVIDER_INTEGRATION_ID_CONFIG));
        if (k8sTokenClient == null) {
            k8sTokenClient = new KubernetesTokenClient();
            k8sTokenClient.initializeK8sClient();
        }
        if (azureTokenClient == null) {
            azureTokenClient = new AzureTokenClient(HTTP_TIMEOUT_MILLIS);
        }
    }

    @Override
    public Mono<AccessToken> getToken(TokenRequestContext request) {
        AccessToken currentToken = accessToken;
        if (currentToken != null && !currentToken.isExpired()) {
            return Mono.just(currentToken);
        }
        synchronized (this) {
            currentToken = accessToken;
            if (currentToken == null || currentToken.isExpired()) {
                refresh();
            }
            return Mono.just(accessToken);
        }
    }

    public AccessToken getCurrentAccessToken() {
        return accessToken;
    }

    public void refresh() {
        logger.info("Refreshing Azure credentials");
        try {
            RetryUtils.exponentialBackoffRetry(
                    () -> {
                        buildSessionCredentials();
                        return null;
                    },
                    maxRetries,
                    retryDelayMillis);
        } catch (MiddlewareCredentialsProviderException | UserCredentialsProviderException e) {
            logger.error("Failed to build Azure credentials after {} retries", maxRetries, e);
            throw e;
        } catch (Exception e) {
            logger.error("Failed to build Azure credentials after {} retries", maxRetries, e);
            throw new CredentialsProviderException("Failed to build Azure credentials", e);
        }
    }

    protected String getKsaToken() throws IOException {
        logger.debug(
                "Generating Kubernetes service account token for namespace={}, serviceAccount={}",
                k8sNamespace,
                k8sServiceAccountName);
        String token =
                k8sTokenClient.createTokenWithAudience(
                        k8sServiceAccountName,
                        k8sNamespace,
                        k8sTokenExpirationSeconds,
                        resourceIdentifier,
                        providerIntegrationId);
        if (StringUtils.isBlank(token)) {
            throw new MiddlewareCredentialsProviderException(
                    "TokenRequest API returned an empty token");
        }
        logger.info(
                "Successfully generated Kubernetes service account token with {}s expiration",
                k8sTokenExpirationSeconds);
        return token.trim();
    }

    private void buildSessionCredentials() throws IOException {
        logger.info("Getting Kubernetes service account token for Azure authentication");
        String ksaToken = getKsaToken();
        if (StringUtils.isBlank(ksaToken)) {
            throw new UserCredentialsProviderException("Kubernetes service account token is empty");
        }
        try {
            accessToken = acquireAccessToken(ksaToken);
            logger.info(
                    "Successfully built Azure credentials with expiration at {}",
                    accessToken.getExpiresAt());
        } catch (RetryableMiddlewareException e) {
            logger.warn("Retryable middleware exception detected", e);
            throw e;
        } catch (Exception e) {
            logger.error("Failed to build Azure credentials", e);
            throw e;
        }
    }

    protected AccessToken acquireAccessToken(String ksaToken) throws IOException {
        TokenResponse response =
                azureTokenClient.exchangeToken(
                        buildTokenEndpoint(), middlewareAppClientId, ksaToken, scope);
        OffsetDateTime expiresAt =
                OffsetDateTime.now()
                        .plusSeconds(response.getExpiresIn())
                        .minusSeconds(EXPIRATION_THRESHOLD_SECONDS);
        return new AccessToken(response.getAccessToken(), expiresAt);
    }

    protected String buildTokenEndpoint() {
        return String.format(
                "https://login.microsoftonline.com/%s/oauth2/v2.0/token", customerTenantId);
    }

    private void setMiddlewareAppClientId(String clientId) {
        ProviderValidationUtils.validateRequiredField(clientId, "Azure client ID", false);
        middlewareAppClientId = clientId;
    }

    private void setCustomerTenantId(String tenantId) {
        ProviderValidationUtils.validateRequiredField(tenantId, "Azure tenant ID", true);
        customerTenantId = tenantId;
    }

    private void setMaxRetries(int value) {
        ProviderValidationUtils.validateNonNegativeStrict(value, "Max retries", false);
        maxRetries = value;
    }

    private void setRetryDelayMillis(int value) {
        ProviderValidationUtils.validateNonNegativeStrict(value, "Retry delay", false);
        retryDelayMillis = value;
    }

    private void setScope(String value) {
        scope =
                StringUtils.isBlank(value)
                        ? AzureCredentialsProviderConfig.AZURE_TOKEN_SCOPE_DEFAULT
                        : value;
    }

    private void setK8sNamespace(String value) {
        ProviderValidationUtils.validateRequiredField(value, "Kubernetes namespace", false);
        k8sNamespace = value;
    }

    private void setK8sServiceAccountName(String value) {
        ProviderValidationUtils.validateRequiredField(
                value, "Kubernetes service account name", false);
        k8sServiceAccountName = value;
    }

    private void setK8sTokenExpirationSeconds(long value) {
        k8sTokenExpirationSeconds =
                ProviderValidationUtils.validatePositive(
                        value, "Kubernetes token expiration", 600L);
    }

    private void setResourceIdentifier(String value) {
        ProviderValidationUtils.validateRequiredField(value, "Resource identifier", false);
        resourceIdentifier = value;
    }

    private void setProviderIntegrationId(String value) {
        ProviderValidationUtils.validateRequiredField(value, "Provider integration ID", false);
        providerIntegrationId = value;
    }

    @Override
    public void close() throws IOException {
        if (azureTokenClient != null) {
            azureTokenClient.close();
        }
    }

    public static final class Builder {
        private String clientId;
        private String tenantId;
        private String k8sNamespace;
        private String k8sServiceAccountName;
        private String scope = AzureCredentialsProviderConfig.AZURE_TOKEN_SCOPE_DEFAULT;
        private int maxRetries = 5;
        private int retryDelayMillis = 2000;
        private long k8sTokenExpirationSeconds = 600L;

        public Builder withClientId(String value) {
            clientId = value;
            return this;
        }

        public Builder withTenantId(String value) {
            tenantId = value;
            return this;
        }

        public Builder withK8sNamespace(String value) {
            k8sNamespace = value;
            return this;
        }

        public Builder withK8sServiceAccountName(String value) {
            k8sServiceAccountName = value;
            return this;
        }

        public Builder withMaxRetries(int value) {
            maxRetries = value;
            return this;
        }

        public Builder withRetryDelay(int value) {
            retryDelayMillis = value;
            return this;
        }

        public Builder withScope(String value) {
            scope = value;
            return this;
        }

        public Builder withK8sTokenExpirationSeconds(long value) {
            k8sTokenExpirationSeconds = value;
            return this;
        }

        public AzureCredentialsProvider build() {
            return new AzureCredentialsProvider(this);
        }
    }
}

package io.automq.credentialproviders.azure;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenRequestContext;
import com.microsoft.azure.storage.blob.ICredentials;
import com.microsoft.rest.v2.http.HttpRequest;
import com.microsoft.rest.v2.http.HttpResponse;
import com.microsoft.rest.v2.policy.RequestPolicy;
import com.microsoft.rest.v2.policy.RequestPolicyOptions;

import io.automq.provider.integration.azure.AzureCredentialsProvider;
import io.automq.provider.integration.azure.AzureCredentialsProviderConfig;
import io.automq.provider.integration.common.exception.CredentialsProviderException;
import io.reactivex.Single;

import org.apache.kafka.common.Configurable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

public class AzureICredentialsTokenProvider implements ICredentials, Configurable {
    private static final Logger logger =
            LoggerFactory.getLogger(AzureICredentialsTokenProvider.class);
    private static final String AUTHORIZATION_HEADER = "Authorization";
    private static final String BEARER_PREFIX = "Bearer ";
    private static final String STORAGE_SCOPE = "https://storage.azure.com/.default";

    private AzureCredentialsProvider tokenCredential;

    public AzureICredentialsTokenProvider() {
    }

    protected AzureICredentialsTokenProvider(AzureCredentialsProvider tokenCredential) {
        this.tokenCredential = tokenCredential;
    }

    @Override
    public RequestPolicy create(RequestPolicy next, RequestPolicyOptions options) {
        return new AzureICredentialsTokenProviderPolicy(next);
    }

    @Override
    public void configure(Map<String, ?> configs) {
        logger.debug("Configuring AzureICredentialsTokenProvider");
        AzureCredentialsProvider credentialsProvider = new AzureCredentialsProvider();
        Map<String, Object> mutableConfig = new HashMap<>(configs);
        mutableConfig.put(AzureCredentialsProviderConfig.AZURE_TOKEN_SCOPE_CONFIG, STORAGE_SCOPE);
        credentialsProvider.configure(mutableConfig);
        tokenCredential = credentialsProvider;
        logger.info("Successfully configured AzureICredentialsTokenProvider");
    }

    private void ensureInitialized() {
        if (tokenCredential == null) {
            throw new CredentialsProviderException(
                    "AzureICredentialsTokenProvider is not initialized; call configure(Map) first");
        }
    }

    private final class AzureICredentialsTokenProviderPolicy implements RequestPolicy {
        private final RequestPolicy nextPolicy;

        private AzureICredentialsTokenProviderPolicy(RequestPolicy nextPolicy) {
            this.nextPolicy = nextPolicy;
        }

        @Override
        public Single<HttpResponse> sendAsync(HttpRequest request) {
            ensureInitialized();
            if (!"https".equals(request.url().getProtocol())) {
                throw new CredentialsProviderException(
                        "Token credentials require a URL using the https protocol scheme");
            }
            try {
                TokenRequestContext requestContext =
                        new TokenRequestContext().addScopes(STORAGE_SCOPE);
                AccessToken accessToken = tokenCredential.getTokenSync(requestContext);
                request.withHeader(AUTHORIZATION_HEADER, BEARER_PREFIX + accessToken.getToken());
                return nextPolicy.sendAsync(request);
            } catch (Exception e) {
                logger.error("Failed to authenticate Azure Storage request", e);
                throw new CredentialsProviderException(
                        "Failed to authenticate Azure Storage request", e);
            }
        }
    }
}

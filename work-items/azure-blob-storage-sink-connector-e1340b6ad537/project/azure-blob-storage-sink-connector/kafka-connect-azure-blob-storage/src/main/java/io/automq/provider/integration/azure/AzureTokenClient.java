package io.automq.provider.integration.azure;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import io.automq.provider.integration.common.exception.CredentialsProviderException;
import io.automq.provider.integration.common.exception.MiddlewareCredentialsProviderException;
import io.automq.provider.integration.common.exception.RetryableMiddlewareException;
import io.automq.provider.integration.common.exception.UserCredentialsProviderException;

import org.apache.http.HttpEntity;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.message.BasicNameValuePair;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;

final class AzureTokenClient implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(AzureTokenClient.class);
    private static final Type JSON_MAP_TYPE = new TypeToken<Map<String, Object>>() {
    }.getType();

    private final CloseableHttpClient httpClient;
    private final Gson gson;

    AzureTokenClient(int timeoutMillis) {
        RequestConfig config =
                RequestConfig.custom()
                        .setSocketTimeout(timeoutMillis)
                        .setConnectTimeout(timeoutMillis)
                        .setConnectionRequestTimeout(timeoutMillis)
                        .build();
        httpClient = HttpClients.custom().setDefaultRequestConfig(config).build();
        gson = new Gson();
    }

    TokenResponse exchangeToken(
            String tokenEndpoint, String clientId, String ksaToken, String scope)
            throws IOException {
        HttpPost request = new HttpPost(tokenEndpoint);
        request.setHeader("Content-Type", "application/x-www-form-urlencoded");
        request.setEntity(
                new UrlEncodedFormEntity(
                        Arrays.asList(
                                new BasicNameValuePair("client_id", clientId),
                                new BasicNameValuePair(
                                        "client_assertion_type",
                                        "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"),
                                new BasicNameValuePair("client_assertion", ksaToken),
                                new BasicNameValuePair("grant_type", "client_credentials"),
                                new BasicNameValuePair("scope", scope)),
                        StandardCharsets.UTF_8));

        logger.debug("Exchanging Kubernetes service account token for Azure access token");
        try (CloseableHttpResponse response = httpClient.execute(request)) {
            int statusCode = response.getStatusLine().getStatusCode();
            HttpEntity responseEntity = response.getEntity();
            String responseBody =
                    responseEntity == null ? "" : EntityUtils.toString(responseEntity);
            if (statusCode == 200) {
                return parseTokenResponse(responseBody);
            }
            handleErrorResponse(statusCode, responseBody);
            throw new IllegalStateException("Azure error response handler returned unexpectedly");
        }
    }

    private TokenResponse parseTokenResponse(String responseBody) {
        Map<String, Object> response = gson.fromJson(responseBody, JSON_MAP_TYPE);
        String accessToken = response == null ? null : (String) response.get("access_token");
        if (accessToken == null || accessToken.trim().isEmpty()) {
            throw new MiddlewareCredentialsProviderException("No access token in Azure response");
        }
        Object expiresInValue = response.get("expires_in");
        if (!(expiresInValue instanceof Number)) {
            throw new MiddlewareCredentialsProviderException(
                    "expires_in missing or not numeric in Azure response");
        }
        long expiresIn = ((Number) expiresInValue).longValue();
        if (expiresIn <= 0) {
            throw new MiddlewareCredentialsProviderException("expires_in must be positive");
        }
        return new TokenResponse(accessToken, expiresIn);
    }

    private void handleErrorResponse(int statusCode, String responseBody) {
        logger.error("Azure token exchange failed, statusCode={}", statusCode);
        if (responseBody == null || responseBody.trim().isEmpty()) {
            if (statusCode >= 500) {
                throw new RetryableMiddlewareException(
                        "Azure token exchange failed: HTTP " + statusCode + " - empty response");
            }
            throw new MiddlewareCredentialsProviderException(
                    "Azure token exchange failed: HTTP " + statusCode + " - empty response");
        }

        try {
            Map<String, Object> errorResponse = gson.fromJson(responseBody, JSON_MAP_TYPE);
            String error = errorResponse == null ? null : (String) errorResponse.get("error");
            String description =
                    errorResponse == null ? null : (String) errorResponse.get("error_description");
            logger.error(
                    "Azure token exchange rejected, statusCode={}, errorCode={}",
                    statusCode,
                    error);
            categorizeAndThrowAzureException(description, statusCode, error);
        } catch (MiddlewareCredentialsProviderException | UserCredentialsProviderException e) {
            throw e;
        } catch (Exception e) {
            logger.error(
                    "Failed to parse Azure token error response, statusCode={}", statusCode, e);
            if (statusCode >= 500) {
                throw new RetryableMiddlewareException(
                        "Azure token exchange failed: HTTP "
                                + statusCode
                                + " - invalid response format",
                        e);
            }
            throw new CredentialsProviderException(
                    "Azure token exchange failed: HTTP "
                            + statusCode
                            + " - invalid response format",
                    e);
        }
    }

    private void categorizeAndThrowAzureException(
            String description, int statusCode, String error) {
        if (description == null) {
            throw new MiddlewareCredentialsProviderException(
                    "Azure token exchange failed: HTTP " + statusCode + " - " + error);
        }
        if (description.contains("AADSTS700024")) {
            throw new RetryableMiddlewareException(
                    "Stale Kubernetes service account token detected");
        }
        if (description.contains("AADSTS700211")) {
            throw new RetryableMiddlewareException(
                    "No matching federated identity record found for issuer");
        }
        if (description.contains("AADSTS700213")) {
            throw new RetryableMiddlewareException(
                    "No matching federated identity credential found");
        }
        if (description.contains("AADSTS700212")) {
            throw new RetryableMiddlewareException(
                    "No matching federated identity record found for audience");
        }
        if (statusCode == 401) {
            throw new RetryableMiddlewareException(
                    "Azure token exchange failed: HTTP " + statusCode + " - " + error);
        }
        if (description.contains("AADSTS90002")) {
            throw new UserCredentialsProviderException(
                    "Customer tenant not found - check tenant ID configuration");
        }
        if (description.contains("AADSTS7000229")) {
            throw new UserCredentialsProviderException(
                    "Azure application service principal missing in tenant");
        }
        if (description.contains("AADSTS700016")) {
            throw new MiddlewareCredentialsProviderException(
                    "Middleware application not found in tenant - invalid client ID");
        }
        if (description.contains("AADSTS1002012")) {
            throw new MiddlewareCredentialsProviderException(
                    "Invalid scope format - scope must have /.default suffix");
        }
        if (description.contains("AADSTS500011")) {
            throw new MiddlewareCredentialsProviderException("Invalid resource specified in scope");
        }
        throw new MiddlewareCredentialsProviderException(
                "Azure token exchange failed: HTTP " + statusCode + " - " + error);
    }

    @Override
    public void close() throws IOException {
        httpClient.close();
    }
}

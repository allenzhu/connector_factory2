package io.automq.connect.http.writer;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.automq.connect.http.HeaderConfigParser;
import io.automq.connect.http.config.HttpSinkConfig;
import io.automq.connect.http.exception.RequestFailureException;

import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpEntity;
import org.apache.http.HttpRequest;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.conn.ConnectTimeoutException;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.message.BasicNameValuePair;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Map;

public class AuthHandlerFactory {
    public static AuthHandler createAuthFactory(
            HttpSinkConfig config, CloseableHttpClient httpClient) {
        switch (config.getAuthType()) {
            case BASIC:
            {
                return new BasicAuthHandler(config);
            }
            case OAUTH2:
            {
                return new OAuth2AuthHandler(httpClient, config);
            }
            case NONE:
            {
                return new NoAuthHandler();
            }
        }
        throw new IllegalArgumentException(
                "Auth method not supported " + (Object) ((Object) config.getAuthType()));
    }

    public static class OAuth2AuthHandler extends AuthHandlerBase {
        private static final Logger log = LoggerFactory.getLogger(OAuth2AuthHandler.class);
        private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
        private final CloseableHttpClient httpClient;
        private final HeaderConfigParser headerConfigParser;
        private JwtGenerator jwtGenerator;

        public OAuth2AuthHandler(CloseableHttpClient httpClient, HttpSinkConfig config) {
            super(config);
            this.httpClient = httpClient;
            this.headerConfigParser = HeaderConfigParser.getInstance();
            if (config.shouldAddJwtToken()) {
                this.jwtGenerator = new JwtGenerator(config);
            }
        }

        @Override
        public boolean retryAuthentication(RequestFailureException rfe) {
            return rfe != null && rfe.statusCode() != null && rfe.statusCode() == 401;
        }

        @Override
        String getAuthorizationHeaderValue() throws IOException {
            CloseableHttpResponse response;
            log.debug("Configuring OAuth2 Authentication for this connection.");
            HttpPost oauthPostRequest = this.createOAuthTokenRequest();
            try {
                response = this.httpClient.execute((HttpUriRequest) oauthPostRequest);
            } catch (SocketTimeoutException | ConnectTimeoutException e) {
                throw new IOException(
                        "Failed to execute HTTP request to fetch an OAuth token as the request"
                                + " timed out.",
                        e);
            } catch (IOException e) {
                throw new IOException("Failed to execute HTTP request to fetch an OAuth token", e);
            }
            int status = response.getStatusLine().getStatusCode();
            if (!WriterUtil.isSuccess(status)) {
                String error = WriterUtil.getResponseContentAsString(response);
                response.close();
                throw new IOException(
                        String.format(
                                "Received a non-2xx response from the configured OAuth token URL."
                                        + " HTTP Response code: %d, %s, url: %s : %s",
                                status,
                                response.getStatusLine().getReasonPhrase(),
                                this.config.getOauthTokenUrl(),
                                error));
            }
            String oauthResponseString = EntityUtils.toString((HttpEntity) response.getEntity());
            response.close();
            Map map = (Map) OBJECT_MAPPER.readValue(oauthResponseString, Map.class);
            String authString = (String) map.get(this.config.getOauthTokenProperty());
            if (authString == null) {
                throw new IOException(
                        String.format(
                                "Could not find auth token in %s field. response fields = %s",
                                this.config.getOauthTokenProperty(), map.keySet()));
            }
            String tokenType = this.capitalize(map.getOrDefault("token_type", "Bearer"));
            return String.format("%s %s", tokenType, authString);
        }

        HttpPost createOAuthTokenRequest() throws IOException {
            ArrayList<BasicNameValuePair> urlParameters = new ArrayList<BasicNameValuePair>();
            urlParameters.add(new BasicNameValuePair("grant_type", "client_credentials"));
            if (StringUtils.isNotBlank((CharSequence) this.config.getOauthClientScope())) {
                urlParameters.add(
                        new BasicNameValuePair("scope", this.config.getOauthClientScope()));
            }
            HttpPost oauthPostRequest = new HttpPost(this.config.getOauthTokenUrl());
            switch (this.config.getOauthSecretsEncoding()) {
                case "header":
                {
                    log.debug("Setting credentials in request header");
                    String auth =
                            this.config.getOauthClientId()
                                    + ":"
                                    + this.config.getOauthClientSecret().value();
                    byte[] encodedAuth =
                            Base64.getEncoder().encode(auth.getBytes(StandardCharsets.UTF_8));
                    String authHeader =
                            "Basic " + new String(encodedAuth, StandardCharsets.UTF_8);
                    oauthPostRequest.addHeader("Authorization", authHeader);
                    break;
                }
                case "url":
                {
                    log.debug("Setting credentials in url");
                    urlParameters.add(
                            new BasicNameValuePair(
                                    "client_id", this.config.getOauthClientId()));
                    urlParameters.add(
                            new BasicNameValuePair(
                                    "client_secret",
                                    this.config.getOauthClientSecret().value()));
                    if (!this.config.shouldAddJwtToken()) break;
                    String jwtToken = this.jwtGenerator.generate();
                    urlParameters.add(new BasicNameValuePair("jwt_token", jwtToken));
                    break;
                }
                default:
                {
                    throw new IOException(
                            String.format(
                                    "Invalid option for Oauth secret encoding: %s",
                                    this.config.getOauthSecretsEncoding()));
                }
            }
            oauthPostRequest.setEntity((HttpEntity) new UrlEncodedFormEntity(urlParameters));
            String oauthHeaders = this.config.getOauthClientHeaders();
            String oauthHeadersSeparator = this.config.getOauthClientHeaderSeparator();
            this.headerConfigParser
                    .parseHeadersConfig(
                            "oauth2.client.headers", oauthHeaders, oauthHeadersSeparator)
                    .forEach(arg_0 -> ((HttpPost) oauthPostRequest).addHeader(arg_0));
            if (oauthPostRequest.containsHeader("Content-Type")) {
                oauthPostRequest.removeHeaders("Content-Type");
            }
            oauthPostRequest.addHeader("Content-Type", "application/x-www-form-urlencoded");
            return oauthPostRequest;
        }

        private String capitalize(Object tokenTypeValue) {
            String tokenType = tokenTypeValue.toString();
            return tokenType.substring(0, 1).toUpperCase() + tokenType.substring(1);
        }
    }

    public static class BasicAuthHandler extends AuthHandlerBase {
        private static final Logger log = LoggerFactory.getLogger(BasicAuthHandler.class);

        BasicAuthHandler(HttpSinkConfig config) {
            super(config);
        }

        @Override
        String getAuthorizationHeaderValue() {
            log.debug("Configuring Basic Authentication for this connection");
            String userpass =
                    String.format(
                            "%s:%s",
                            this.config.getAuthUsername(), this.config.getAuthPassword().value());
            return String.format(
                    "Basic %s",
                    new String(
                            Base64.getEncoder().encode(userpass.getBytes(StandardCharsets.UTF_8)),
                            StandardCharsets.UTF_8));
        }

        @Override
        public boolean retryAuthentication(RequestFailureException rfe) {
            return false;
        }
    }

    abstract static class AuthHandlerBase implements AuthHandler {
        final HttpSinkConfig config;

        protected AuthHandlerBase(HttpSinkConfig config) {
            this.config = config;
        }

        @Override
        public void configureAuthentication(HttpRequest... requests) throws IOException {
            String authValue = this.getAuthorizationHeaderValue();
            if (authValue != null) {
                for (HttpRequest request : requests) {
                    if (request == null) continue;
                    request.setHeader("Authorization", authValue);
                }
            }
        }

        abstract String getAuthorizationHeaderValue() throws IOException;
    }

    static class NoAuthHandler implements AuthHandler {
        NoAuthHandler() {
        }

        @Override
        public void configureAuthentication(HttpRequest... requests) {
        }

        @Override
        public boolean retryAuthentication(RequestFailureException rfe) {
            return false;
        }
    }

    public static interface AuthHandler {
        public void configureAuthentication(HttpRequest... var1) throws IOException;

        public boolean retryAuthentication(RequestFailureException var1);
    }
}

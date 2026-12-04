package io.automq.connect.operations.http.operation;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.automq.connect.operations.OperationContext;
import io.automq.connect.utils.Strings;
import io.automq.connect.utils.collect.Destination;
import io.automq.connect.utils.collect.ImmutableSet;

import org.apache.http.HttpEntity;
import org.apache.http.HttpHost;
import org.apache.http.HttpResponse;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.concurrent.FutureCallback;
import org.apache.http.message.BasicNameValuePair;
import org.apache.http.nio.client.HttpAsyncClient;
import org.apache.http.util.EntityUtils;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.log4j.Appender;
import org.apache.log4j.LogManager;
import org.apache.log4j.spi.Filter;
import org.apache.log4j.spi.LoggingEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Enumeration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class HttpOperationContext<ConfigT extends HttpOperationConfig> extends OperationContext<ConfigT> {
    private static final Logger log = LoggerFactory.getLogger(HttpOperationContext.class);
    private final HttpAsyncClient sharedClient;
    private String authorizationHeader;

    protected HttpOperationContext(
            ConfigT config,
            String entityName,
            String topicName,
            Map<String, ?> entityPartition,
            Destination<SourceRecord> recordQueue,
            HttpAsyncClient client,
            Time clock) {
        super(config, entityName, topicName, entityPartition, recordQueue, clock);
        this.sharedClient = client;
        this.addLoggingFilter();
    }

    public HttpAsyncClient httpClient() {
        return this.sharedClient;
    }

    public void configureRequest(HttpRequestBase request, boolean forceAuthRefresh)
            throws OAuthException {
        this.addProxyIfApplicable(request);
        try {
            this.addAuthorizationHeader(request, forceAuthRefresh);
        } catch (IOException e) {
            throw new OAuthException(e);
        }
    }

    public String baseUrl() {
        return ((HttpOperationConfig) this.config()).serviceUrl();
    }

    protected String addAuthorizationHeader(HttpRequestBase request, boolean forceRefresh)
            throws OAuthException, IOException {
        String authString = this.getAuthorizationHeader(forceRefresh);
        if (authString != null) {
            request.addHeader("Authorization", authString);
        }
        return authString;
    }

    protected String getAuthorizationHeader(boolean forceRefresh)
            throws OAuthException, IOException {
        String authString = this.authorizationHeader;
        if (authString != null && !forceRefresh) {
            return authString;
        }
        switch (((HttpOperationConfig) this.config()).authType()) {
            case BASIC:
                {
                    log.debug("Configuring Basic Authentication for this connection");
                    String userpass =
                            String.format(
                                    "%s:%s",
                                    ((HttpOperationConfig) this.config()).authUsername(),
                                    ((HttpOperationConfig) this.config()).authPassword().value());
                    authString =
                            String.format(
                                    "Basic %s",
                                    new String(
                                            Base64.getEncoder()
                                                    .encode(
                                                            userpass.getBytes(
                                                                    StandardCharsets.UTF_8)),
                                            StandardCharsets.UTF_8));
                    break;
                }
            case OAUTH2:
                {
                    log.debug("Configuring OAuth2 Authentication for this connection");
                    HttpPost oauthPostRequest = this.setupOAuthPostRequest(this.config());
                    Future<HttpResponse> future =
                            this.httpClient().execute(oauthPostRequest, new NoOpCallback());
                    try {
                        HttpResponse response = future.get(30L, TimeUnit.SECONDS);
                        int status = response.getStatusLine().getStatusCode();
                        if (!this.isSuccess(status)) {
                            String error = EntityUtils.toString((HttpEntity) response.getEntity());
                            throw new IOException(
                                    String.format(
                                            "HTTP Response code: %d, %s, url:%s : %s",
                                            status,
                                            response.getStatusLine().getReasonPhrase(),
                                            ((HttpOperationConfig) this.config()).oauthTokenUrl(),
                                            error));
                        }
                        ObjectMapper mapper = new ObjectMapper();
                        String oauthResponseString =
                                EntityUtils.toString((HttpEntity) response.getEntity());
                        Map<?, ?> map = mapper.readValue(oauthResponseString, Map.class);
                        if (map.get(((HttpOperationConfig) this.config()).oauthTokenProperty())
                                == null) {
                            throw new OAuthException(
                                    String.format(
                                            "Could not find auth token in '%s' field; response"
                                                + " fields = %s",
                                            ((HttpOperationConfig) this.config())
                                                    .oauthTokenProperty(),
                                            map.keySet()));
                        }
                        authString =
                                String.format(
                                        "Bearer %s",
                                        map.get(
                                                ((HttpOperationConfig) this.config())
                                                        .oauthTokenProperty()));
                        break;
                    } catch (ExecutionException e) {
                        future.cancel(true);
                        throw new OAuthException(
                                String.format(
                                        "Error completing OAuth token request %s: %s",
                                        oauthPostRequest.getRequestLine(),
                                        e.getCause().getMessage()),
                                e.getCause());
                    } catch (InterruptedException e) {
                        future.cancel(true);
                        throw new OAuthException("Request Interrupted");
                    } catch (TimeoutException e) {
                        future.cancel(true);
                        throw new OAuthException(
                                String.format(
                                        "Unable to complete OAuth token request %s within %d %s",
                                        oauthPostRequest.getRequestLine(),
                                        30,
                                        TimeUnit.SECONDS.toString().toLowerCase()));
                    }
                }
            case BEARER:
                {
                    log.debug("Configuring Bearer Authentication for this connection");
                    authString =
                            String.format(
                                    "Bearer %s",
                                    ((HttpOperationConfig) this.config())
                                            .bearerAuthToken()
                                            .value());
                    break;
                }
        }
        if (authString != null) {
            this.authorizationHeader = authString;
        }
        return authString;
    }

    protected void addProxyIfApplicable(HttpRequestBase request) {
        if (Strings.isNullOrEmpty((String) ((HttpOperationConfig) this.config()).proxyHost())
                || ((HttpOperationConfig) this.config()).proxyPort() == 0) {
            return;
        }
        log.info(
                "Establishing proxy host:port {}:{} for Http {}",
                new Object[] {
                    ((HttpOperationConfig) this.config()).proxyHost(),
                    ((HttpOperationConfig) this.config()).proxyPort(),
                    request.getMethod()
                });
        HttpHost proxy =
                new HttpHost(
                        ((HttpOperationConfig) this.config()).proxyHost(),
                        ((HttpOperationConfig) this.config()).proxyPort());
        RequestConfig proxyConfig = RequestConfig.custom().setProxy(proxy).build();
        request.setConfig(proxyConfig);
    }

    protected boolean isSuccess(int status) {
        return status > 199 && status < 300;
    }

    private void addLoggingFilter(Appender appender) {
        for (Filter existingFilter = appender.getFilter();
                existingFilter != null;
                existingFilter = existingFilter.getNext()) {
            if (!(existingFilter instanceof DenyAuthorizationLoggingFilter)) continue;
            return;
        }
        appender.addFilter((Filter) new DenyAuthorizationLoggingFilter());
    }

    private void addLoggingFilter(org.apache.log4j.Logger logger) {
        Enumeration appenders = logger.getAllAppenders();
        while (appenders.hasMoreElements()) {
            Appender appender = (Appender) appenders.nextElement();
            this.addLoggingFilter(appender);
        }
    }

    private void addLoggingFilter() {
        org.apache.log4j.Logger logger = org.apache.log4j.Logger.getRootLogger();
        this.addLoggingFilter(logger);
        Enumeration loggers = LogManager.getCurrentLoggers();
        while (loggers.hasMoreElements()) {
            logger = (org.apache.log4j.Logger) loggers.nextElement();
            this.addLoggingFilter(logger);
        }
    }

    protected HttpPost setupOAuthPostRequest(ConfigT config) throws OAuthException, IOException {
        ArrayList<BasicNameValuePair> urlParameters = new ArrayList<BasicNameValuePair>();
        urlParameters.add(new BasicNameValuePair("grant_type", "client_credentials"));
        if (Strings.isNotBlank((String) ((HttpOperationConfig) config).oauthClientScope())) {
            urlParameters.add(
                    new BasicNameValuePair(
                            "scope", ((HttpOperationConfig) config).oauthClientScope()));
        }
        HttpPost oauthPostRequest = new HttpPost(((HttpOperationConfig) config).oauthTokenUrl());
        this.addProxyIfApplicable((HttpRequestBase) oauthPostRequest);
        switch (((HttpOperationConfig) config).oauthClientSendMode()) {
            case HEADER:
                {
                    log.debug("Setting credentials in request header");
                    String auth =
                            ((HttpOperationConfig) config).oauthClientId()
                                    + ":"
                                    + ((HttpOperationConfig) config).oauthClientSecret().value();
                    byte[] encodedAuth =
                            Base64.getEncoder().encode(auth.getBytes(StandardCharsets.UTF_8));
                    String authHeader = "Basic " + new String(encodedAuth, StandardCharsets.UTF_8);
                    oauthPostRequest.addHeader("Authorization", authHeader);
                    break;
                }
            case URL:
                {
                    log.debug("Setting credentials in url");
                    urlParameters.add(
                            new BasicNameValuePair(
                                    "client_id", ((HttpOperationConfig) config).oauthClientId()));
                    urlParameters.add(
                            new BasicNameValuePair(
                                    "client_secret",
                                    ((HttpOperationConfig) config).oauthClientSecret().value()));
                    break;
                }
            default:
                {
                    throw new OAuthException(
                            String.format(
                                    "Invalid option for OAuth2 client send mode: %s",
                                    new Object[] {
                                        ((HttpOperationConfig) config).oauthClientSendMode()
                                    }));
                }
        }
        oauthPostRequest.setEntity((HttpEntity) new UrlEncodedFormEntity(urlParameters));
        oauthPostRequest.addHeader("Content-Type", "application/x-www-form-urlencoded");
        return oauthPostRequest;
    }

    protected static class NoOpCallback implements FutureCallback<HttpResponse> {
        protected NoOpCallback() {}

        public void completed(HttpResponse response) {}

        public void failed(Exception ex) {}

        public void cancelled() {}
    }

    private static class DenyAuthorizationLoggingFilter extends Filter {
        private static final Set<String> APPLICABLE_LOGGERS =
                ImmutableSet.of("org.apache.http.wire", "org.apache.http.headers");

        private DenyAuthorizationLoggingFilter() {}

        public int decide(LoggingEvent loggingEvent) {
            if (loggingEvent != null
                    && APPLICABLE_LOGGERS.contains(loggingEvent.getLoggerName())
                    && loggingEvent.getRenderedMessage() != null
                    && loggingEvent.getRenderedMessage().contains("Authorization")) {
                return -1;
            }
            return 0;
        }
    }
}

package io.automq.connect.http.writer;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;

import io.automq.connect.http.HeaderConfigParser;
import io.automq.connect.http.TemplateUrlUtils;
import io.automq.connect.http.config.BehaviorOnError;
import io.automq.connect.http.config.BehaviorOnNullValues;
import io.automq.connect.http.config.HttpSinkConfig;
import io.automq.connect.http.config.RequestMethod;
import io.automq.connect.http.exception.NullRecordException;
import io.automq.connect.http.exception.ReportingFailureException;
import io.automq.connect.http.exception.RequestFailureException;
import io.automq.connect.reporter.Reporter;
import io.automq.connect.utils.retry.BackoffPolicies;
import io.automq.connect.utils.retry.BackoffPolicy;
import io.automq.connect.utils.retry.RetriableHttpStatusCodes;
import io.automq.connect.utils.retry.RetryCounter;

import org.apache.commons.text.StringSubstitutor;
import org.apache.http.Consts;
import org.apache.http.HttpEntity;
import org.apache.http.HttpRequest;
import org.apache.http.NoHttpResponseException;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.client.methods.HttpEntityEnclosingRequestBase;
import org.apache.http.client.methods.HttpPatch;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.conn.ConnectTimeoutException;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.header.Headers;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringTokenizer;

import javax.annotation.Nullable;

public class HttpWriterImpl implements HttpWriter {
    private static final Logger log = LoggerFactory.getLogger(HttpWriterImpl.class);
    private static final String TOPIC_PLACEHOLDER = "${topic}";
    private static final String KEY_PLACEHOLDER = "${key}";
    private final HttpSinkConfig config;
    private final Map<String, List<SinkRecord>> batches = new HashMap<String, List<SinkRecord>>();
    private final CloseableHttpClient httpClient;
    private final HttpEntityEnclosingRequestBase request;
    BodyFormatter jsonBodyFormatter;
    @Nullable private final HttpRequestBase deleteRequest;
    private final Map<String, Headers> headersMap = new HashMap<String, Headers>();
    private final BehaviorOnError behaviorOnError;
    private final RetriableHttpStatusCodes retriableHttpStatusCodes;
    private final BodyFormatter bodyFormatter;
    private final HttpReporterFactory httpReporterFactory;
    private final AuthHandlerFactory.AuthHandler authHandler;
    private final HeaderConfigParser headerConfigParser;

    public HttpWriterImpl(HttpSinkConfig config, Reporter reporter) throws IOException {
        this(config, reporter, new HttpClientFactory(config).createClient());
        this.jsonBodyFormatter = new BodyFormatterFactory.JsonBodyFormatter(config);
    }

    HttpWriterImpl(HttpSinkConfig config, Reporter reporter, CloseableHttpClient httpClient)
            throws IOException {
        this(
                config,
                reporter,
                httpClient,
                AuthHandlerFactory.createAuthFactory(config, httpClient));
    }

    HttpWriterImpl(
            HttpSinkConfig config,
            Reporter reporter,
            CloseableHttpClient httpClient,
            AuthHandlerFactory.AuthHandler authHandler)
            throws IOException {
        this.config = config;
        this.httpReporterFactory =
                new HttpReporterFactory(config.reportErrorAs(), reporter, config.behaviorOnError());
        this.httpClient = httpClient;
        this.authHandler = authHandler;
        this.retriableHttpStatusCodes = config.getRetriableStatusCodes();
        this.bodyFormatter = BodyFormatterFactory.create(config);
        this.behaviorOnError = config.behaviorOnError();
        this.request = this.createRequest(config.getRequestMethod());
        this.headerConfigParser = HeaderConfigParser.getInstance();
        this.configureRequest((HttpRequestBase) this.request);
        if (config.getBehaviorOnNullValues() == BehaviorOnNullValues.DELETE) {
            this.deleteRequest = new HttpDelete();
            this.configureRequest(this.deleteRequest);
        } else {
            this.deleteRequest = null;
        }
    }

    private HttpEntityEnclosingRequestBase createRequest(RequestMethod method) {
        switch (method) {
            case PUT:
            {
                return new HttpPut();
            }
            case POST:
            {
                return new HttpPost();
            }
            case PATCH:
            {
                return new HttpPatch();
            }
        }
        throw new ConnectException("Unsupported method " + (Object) ((Object) method));
    }

    private boolean isRetriable(RequestFailureException rfe) {
        if (rfe.statusCode() != null) {
            return this.retriableHttpStatusCodes.shouldRetry(rfe.statusCode().intValue());
        }
        return rfe.exception() instanceof SocketException
                || rfe.exception() instanceof SocketTimeoutException
                || rfe.exception() instanceof ConnectTimeoutException
                || rfe.exception() instanceof NoHttpResponseException;
    }

    private void configureRequest(HttpRequestBase requestBase) throws IOException {
        this.authHandler.configureAuthentication(new HttpRequest[]{requestBase});
        this.headerConfigParser
                .parseHeadersConfig(
                        "headers", this.config.getHeaders(), this.config.getHeaderSeparator())
                .forEach(arg_0 -> ((HttpRequestBase) requestBase).addHeader(arg_0));
    }

    @Override
    public void write(Collection<SinkRecord> records) throws NullRecordException {
        try (HttpAsyncReporter reporter = this.httpReporterFactory.createReporter();) {
            for (SinkRecord record : records) {
                String formattedKeyPattern =
                        this.config
                                .getBatchKeyPattern()
                                .replace(
                                        KEY_PLACEHOLDER,
                                        record.key() == null ? "" : record.key().toString())
                                .replace(TOPIC_PLACEHOLDER, record.topic());
                if (record.value() != null) {
                    if (this.batches.containsKey(formattedKeyPattern)
                            && this.headersMap.containsKey(formattedKeyPattern)
                            && record.headers().equals(this.headersMap.get(formattedKeyPattern))) {
                        this.batches.get(formattedKeyPattern).add(record);
                    } else {
                        if (this.batches.containsKey(formattedKeyPattern)) {
                            this.sendBatch(reporter, formattedKeyPattern);
                        }
                        this.batches.put(
                                formattedKeyPattern,
                                new ArrayList<SinkRecord>(Collections.singletonList(record)));
                        this.headersMap.put(formattedKeyPattern, record.headers());
                    }
                    if (this.batches.get(formattedKeyPattern).size()
                            < this.config.getBatchMaxSize()) continue;
                    this.sendBatch(reporter, formattedKeyPattern);
                    continue;
                }
                this.handleTombstone(record, formattedKeyPattern, reporter);
            }
            this.flushBatches(reporter);
        }
    }

    String getFormattedUrl(List<SinkRecord> records) {
        String url;
        try {
            String keyAndTopicSubstitutedURL = this.getFormattedUrl(records.get(0));
            if (!TemplateUrlUtils.doesUrlContainInterestingTemplateTokens(
                    keyAndTopicSubstitutedURL)) {
                return keyAndTopicSubstitutedURL;
            }
            url = keyAndTopicSubstitutedURL;
            if (records.size() > 1) {
                throw new ConnectException("Batch size with template URL should be 1.");
            }
            Set<String> interestingObjects =
                    TemplateUrlUtils.getInterestingTemplateTokensFromUrl(url);
            String formattedBody = this.jsonBodyFormatter.formatBody(records);
            formattedBody = this.extractJsonPayload(formattedBody);
            JsonObject root = JsonParser.parseString((String) formattedBody).getAsJsonObject();
            HashMap<String, String> valuesMap = new HashMap<String, String>();
            for (String object : interestingObjects) {
                StringTokenizer objectTokenizer = new StringTokenizer(object, ".");
                JsonObject currentNode = root;
                while (objectTokenizer.hasMoreTokens()) {
                    String token = objectTokenizer.nextToken();
                    JsonElement element = currentNode.get(token);
                    if (element == null) {
                        throw new ConnectException(
                                "Template parameter: "
                                        + object
                                        + " expected in the URL is not present in the Kafka"
                                        + " record.");
                    }
                    if (element instanceof JsonObject) {
                        currentNode = (JsonObject) element;
                        continue;
                    }
                    if (element instanceof JsonPrimitive) {
                        valuesMap.put(object, element.getAsString());
                        continue;
                    }
                    throw new ConnectException(
                            "Unsupported literal: "
                                    + element
                                    + " encountered in the Kafka record.");
                }
            }
            StringSubstitutor s = new StringSubstitutor(valuesMap);
            url = s.replace(url);
        } catch (Exception e) {
            throw new ConnectException((Throwable) e);
        }
        return url;
    }

    String getFormattedUrl(SinkRecord record) {
        try {
            return this.config
                    .getHttpApiUrl()
                    .replace(
                            KEY_PLACEHOLDER,
                            record.key() == null
                                    ? ""
                                    : UriUtils.encodePathComponent(record.key().toString()))
                    .replace(TOPIC_PLACEHOLDER, UriUtils.encodePathComponent(record.topic()));
        } catch (UnsupportedEncodingException e) {
            throw new ConnectException((Throwable) e);
        }
    }

    String extractJsonPayload(String formattedBody) {
        int prefixIndex = formattedBody.indexOf(this.config.getBatchPrefix());
        formattedBody =
                prefixIndex == 0
                        ? formattedBody.substring(this.config.getBatchPrefix().length())
                        : formattedBody;
        int suffixIndex = formattedBody.lastIndexOf(this.config.getBatchSuffix());
        String string =
                formattedBody =
                        suffixIndex != -1
                                && suffixIndex
                                == formattedBody.length()
                                - this.config.getBatchSuffix().length()
                                ? formattedBody.substring(0, suffixIndex)
                                : formattedBody;
        if (this.config.isBatchJsonAsArray()) {
            formattedBody = formattedBody.substring(1, formattedBody.length() - 1);
        }
        return formattedBody;
    }

    private void handleTombstone(
            SinkRecord record, String formattedKeyPattern, HttpAsyncReporter reporter)
            throws NullRecordException {
        if (this.config.getBehaviorOnNullValues() == BehaviorOnNullValues.FAIL) {
            String errorMsg =
                    String.format(
                            "Found record with topic=%s, partition=%s, offset=%s and key=%s having"
                                    + " value as NULL, failing the Connect task.",
                            record.topic(),
                            record.kafkaPartition(),
                            record.kafkaOffset(),
                            record.key());
            throw new NullRecordException(errorMsg);
        }
        if (this.config.getBehaviorOnNullValues() == BehaviorOnNullValues.DELETE) {
            if (this.config.sendDeleteInOrder()) {
                this.sendBatch(reporter, formattedKeyPattern);
            }
            this.sendDelete(record, reporter);
        } else if (this.config.getBehaviorOnNullValues() == BehaviorOnNullValues.LOG) {
            log.warn(
                    "Record with topic={}, partition={}, offset={} and key={} having value as NULL,"
                            + " ignoring and processing subsequent records.",
                    new Object[]{
                            record.topic(), record.kafkaPartition(), record.kafkaOffset(), record.key()
                    });
        } else {
            log.trace(
                    "Ignoring record with topic={}, partition={}, offset={} and key={} having value"
                            + " as NULL and processing subsequent records.",
                    new Object[]{
                            record.topic(), record.kafkaPartition(), record.kafkaOffset(), record.key()
                    });
        }
    }

    private void flushBatches(HttpAsyncReporter reporter) {
        new HashSet<String>(this.batches.keySet())
                .forEach(key -> this.sendBatch(reporter, (String) key));
    }

    private void sendBatch(HttpAsyncReporter reporter, String formattedKeyPattern) {
        try {
            List<SinkRecord> records = this.batches.get(formattedKeyPattern);
            if (records == null || records.isEmpty()) {
                log.debug(
                        "Skipping send batch since there are no records to send for the pattern:"
                                + " {}",
                        (Object) formattedKeyPattern);
                return;
            }
            String formattedUrl = this.getFormattedUrl(records);
            String payloadString = this.bodyFormatter.formatBody(records);
            StringEntity payload = new StringEntity(payloadString, Consts.UTF_8);
            for (Header header : this.headersMap.get(formattedKeyPattern)) {
                String value = header.value() == null ? null : header.value().toString();
                this.request.addHeader(header.key(), value);
            }
            this.request.setURI(URI.create(formattedUrl));
            this.request.setEntity((HttpEntity) payload);
            log.debug(
                    "Submitting {} request with {} records",
                    (Object) this.request.getMethod(),
                    (Object) records.size());
            log.trace("URL: {} Payload: {}", (Object) formattedUrl, (Object) payload);
            this.executeRequestWithBackOff(records, formattedUrl, payloadString, reporter);
            this.clearBatch(formattedKeyPattern);
        } catch (ReportingFailureException
                | RequestFailureException
                | IOException
                | IllegalArgumentException e) {
            this.clearBatch(formattedKeyPattern);
            this.handleException((Exception) e);
        }
    }

    private void clearBatch(String formattedKeyPattern) {
        for (Header header : this.headersMap.get(formattedKeyPattern)) {
            this.request.removeHeaders(header.key());
        }
        this.batches.remove(formattedKeyPattern);
        this.headersMap.remove(formattedKeyPattern);
    }

    private void executeRequestWithBackOff(
            List<SinkRecord> records,
            String formattedUrl,
            String payloadString,
            HttpAsyncReporter reporter) {
        RetryCounter retryCounter = createRetryCounter();
        boolean resetCounterAfterReauthenticate = true;
        try {
            while (true) {
                RequestFailureException failure =
                        executeBatchRequest(records, formattedUrl, payloadString, reporter);
                if (failure == null) {
                    return;
                }
                if (isRetriable(failure)) {
                    resetCounterAfterReauthenticate =
                            maybeReauthenticate(
                                    retryCounter, resetCounterAfterReauthenticate, failure);
                    log.debug(
                            "Backing off after failing to execute HTTP request for {} records",
                            records.size(),
                            failure);
                    try {
                        retryCounter.backoffAfterFailedAttempt();
                        continue;
                    } catch (RetryCounter.RetryCounterException retryEx) {
                        log.trace("RetryCounter exception", retryEx);
                    }
                } else {
                    log.debug(
                            "Failed to execute HTTP request for {} records",
                            records.size(),
                            failure);
                }
                reporter.reportFailedBatchRequest(records, failure);
                throw failure;
            }
        } finally {
            retryCounter.close();
        }
    }

    private boolean maybeReauthenticate(
            RetryCounter retryCounter, boolean shouldResetCounter, RequestFailureException rfe) {
        if (this.authHandler.retryAuthentication(rfe)) {
            try {
                log.info("Re-authenticating");
                this.authHandler.configureAuthentication(
                        new HttpRequest[]{this.request, this.deleteRequest});
                if (shouldResetCounter) {
                    retryCounter.reset();
                }
                shouldResetCounter = false;
            } catch (IOException e) {
                log.error("Re-authentication failed", (Throwable) e);
            }
        }
        return shouldResetCounter;
    }

    private RequestFailureException executeBatchRequest(
            List<SinkRecord> records,
            String formattedUrl,
            String payloadString,
            HttpAsyncReporter reporter) {
        try (CloseableHttpResponse httpResponse =
                     this.httpClient.execute((HttpUriRequest) this.request);) {
            int status = httpResponse.getStatusLine().getStatusCode();
            String responseContent = WriterUtil.getResponseContentAsString(httpResponse);
            if (!WriterUtil.isSuccess(status)) {
                RequestFailureException requestFailureException =
                        new RequestFailureException(
                                status,
                                httpResponse.getStatusLine().getReasonPhrase(),
                                payloadString,
                                formattedUrl,
                                responseContent,
                                null,
                                null,
                                !this.config.csfleEnabled());
                return requestFailureException;
            }
            reporter.reportSuccess(records, responseContent);
            log.trace(
                    "Response code: {}, message: {}",
                    (Object) status,
                    (Object) httpResponse.getStatusLine().getReasonPhrase());
            return null;
        } catch (Exception e) {
            boolean bl;
            String errorMsg =
                    "Exception while processing HTTP request for a batch of "
                            + records.size()
                            + " records.";
            if (!this.config.csfleEnabled()) {
                bl = true;
                return new RequestFailureException(
                        null, null, payloadString, formattedUrl, null, e, errorMsg, bl);
            }
            bl = false;
            return new RequestFailureException(
                    null, null, payloadString, formattedUrl, null, e, errorMsg, bl);
        }
    }

    private void handleException(Exception e) {
        if (this.behaviorOnError == BehaviorOnError.FAIL) {
            throw new ConnectException((Throwable) e);
        }
        if (this.behaviorOnError == BehaviorOnError.LOG) {
            log.error("HTTP request failed", e);
        } else {
            log.trace("HTTP request failed", e);
        }
    }

    private void sendDelete(SinkRecord record, HttpAsyncReporter reporter) {
        if (record.key() == null) {
            log.warn("Unable to perform DELETE for null key");
            return;
        }
        try {
            String formattedUrl = this.config.getHttpApiUrl();
            if (formattedUrl.contains(TOPIC_PLACEHOLDER)
                    || formattedUrl.contains(KEY_PLACEHOLDER)) {
                formattedUrl = this.getFormattedUrl(record);
            } else {
                formattedUrl = formattedUrl + "/" + record.key();
            }
            this.deleteRequest.setURI(URI.create(formattedUrl));
            log.trace("Submitting {}", this.deleteRequest.getMethod());
            RetryCounter retryCounter = createRetryCounter();
            boolean resetCounterAfterReauthenticate = true;
            try {
                while (true) {
                    RequestFailureException failure =
                            executeDeleteRequest(record, formattedUrl, reporter);
                    if (failure == null) {
                        return;
                    }
                    if (isRetriable(failure)) {
                        resetCounterAfterReauthenticate =
                                maybeReauthenticate(
                                        retryCounter, resetCounterAfterReauthenticate, failure);
                        String errorMsg =
                                String.format(
                                        "Failed to execute DELETE request for record with topic=%s,"
                                                + " partition=%s, offset=%s and key=%s, backing off",
                                        record.topic(),
                                        record.kafkaPartition(),
                                        record.kafkaOffset(),
                                        record.key());
                        log.trace(errorMsg);
                        failure.message(errorMsg);
                        try {
                            retryCounter.backoffAfterFailedAttempt();
                            continue;
                        } catch (RetryCounter.RetryCounterException retryEx) {
                            log.trace("RetryCounter exception", retryEx);
                        }
                    } else {
                        String errorMsg =
                                String.format(
                                        "Failed to execute DELETE request for record with topic=%s,"
                                                + " partition=%s, offset=%s and key=%s.",
                                        record.topic(),
                                        record.kafkaPartition(),
                                        record.kafkaOffset(),
                                        record.key());
                        log.trace(errorMsg);
                    }
                    reporter.reportFailedDeleteOperation(record, failure);
                    throw failure;
                }
            } finally {
                retryCounter.close();
            }
        } catch (ReportingFailureException | RequestFailureException | IllegalArgumentException e) {
            this.handleException(e);
        }
    }

    protected RetryCounter createRetryCounter() {
        return RetryCounter.using(
                (int) 1,
                (int) this.config.getMaxRetries(),
                (BackoffPolicy)
                        BackoffPolicies.exponentialJitter(
                                (Duration) Duration.ofMillis(this.config.getRetryBackoffMs())));
    }

    private RequestFailureException executeDeleteRequest(
            SinkRecord record, String formattedUrl, HttpAsyncReporter reporter) {
        try (CloseableHttpResponse httpResponse =
                     this.httpClient.execute((HttpUriRequest) this.deleteRequest);) {
            int status = httpResponse.getStatusLine().getStatusCode();
            String responseContent = WriterUtil.getResponseContentAsString(httpResponse);
            if (!WriterUtil.isSuccess(status)) {
                RequestFailureException requestFailureException =
                        new RequestFailureException(
                                status,
                                httpResponse.getStatusLine().getReasonPhrase(),
                                null,
                                formattedUrl,
                                responseContent,
                                null,
                                null,
                                !this.config.csfleEnabled());
                return requestFailureException;
            }
            reporter.reportSuccess(Collections.singletonList(record), responseContent);
            log.trace(
                    "Response code: {}, message: {}",
                    (Object) status,
                    (Object) httpResponse.getStatusLine().getReasonPhrase());
            return null;
        } catch (Exception e) {
            boolean bl;
            String errorMsg =
                    String.format(
                            "Exception processing DELETE request for record from topic '%s'"
                                    + " partition %d, offset %d",
                            record.topic(), record.kafkaPartition(), record.kafkaOffset());
            if (!this.config.csfleEnabled()) {
                bl = true;
                return new RequestFailureException(
                        null, null, null, formattedUrl, null, e, errorMsg, bl);
            }
            bl = false;
            return new RequestFailureException(
                    null, null, null, formattedUrl, null, e, errorMsg, bl);
        }
    }

    Map<String, List<SinkRecord>> getBatches() {
        return this.batches;
    }
}

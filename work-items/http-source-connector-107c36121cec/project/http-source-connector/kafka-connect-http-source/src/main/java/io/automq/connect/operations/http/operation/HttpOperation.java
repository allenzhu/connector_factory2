package io.automq.connect.operations.http.operation;

import io.automq.connect.operations.Operation;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpResponse;
import org.apache.http.NameValuePair;
import org.apache.http.StatusLine;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.client.utils.DateUtils;
import org.apache.http.concurrent.FutureCallback;
import org.apache.http.entity.ContentType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public abstract class HttpOperation<
                ContextT extends HttpOperationContext<? extends HttpOperationConfig>>
        extends Operation<ContextT> {
    private static final Logger log = LoggerFactory.getLogger(HttpOperation.class);
    protected static final int TOO_MANY_REQUESTS = 429;
    protected final String urlPath;
    private boolean refreshAuthorization = false;
    private final Map<String, HttpResponseParser> parsersByContentType =
            new HashMap<String, HttpResponseParser>();
    private ContentType preferredContentType;
    private Set<ContentType> allowedContentTypes = Collections.emptySet();
    private ContentType defaultContentType;
    private int successiveConnectionFailures = 0;

    public HttpOperation(
            ContextT context, String entityName, String urlPath, Map<String, ?> offset) {
        super(context, entityName, offset);
        this.urlPath = urlPath.startsWith("/") ? urlPath.substring(1) : urlPath;
    }

    public HttpOperation registerResponseParsers(HttpResponseParser... parsers) {
        HashSet<ContentType> allowedContentTypes =
                new HashSet<ContentType>(this.allowedContentTypes);
        for (HttpResponseParser parser : parsers) {
            List<ContentType> supportedContentType;
            if (parser == null || (supportedContentType = parser.supportedContentTypes()).isEmpty())
                continue;
            if (this.preferredContentType == null) {
                this.preferredContentType = supportedContentType.get(0);
            }
            allowedContentTypes.addAll(supportedContentType);
            supportedContentType.forEach(
                    type ->
                            this.parsersByContentType.putIfAbsent(
                                    type.toString().toLowerCase(), parser));
        }
        this.allowedContentTypes = Collections.unmodifiableSet(allowedContentTypes);
        return this;
    }

    public HttpOperation defaultContentType(ContentType mediaType) {
        this.defaultContentType = mediaType;
        return this;
    }

    public ContentType defaultContentType() {
        return this.defaultContentType;
    }

    public ContentType preferredContentType() {
        return this.preferredContentType;
    }

    public Set<ContentType> allowedContentTypes() {
        return this.allowedContentTypes;
    }

    protected Future<Integer> doStart() {
        return this.executeRequest(this.createRequest());
    }

    protected HttpRequestBase createRequest() {
        HttpRequestBase request = this.createBaseRequest();
        this.configureHeaders(request);
        request.setURI(this.requestUri());
        return request;
    }

    protected HttpRequestBase createBaseRequest() {
        return new HttpGet();
    }

    protected void configureHeaders(HttpRequestBase request) {
        ((HttpOperationContext) this.context).configureRequest(request, this.refreshAuthorization);
        this.configureNonAuthHeaders(request);
    }

    protected void configureNonAuthHeaders(HttpRequestBase request) {
        if (this.preferredContentType != null) {
            request.addHeader("Content-Type", this.preferredContentType.toString());
        }
        this.allowedContentTypes().forEach(type -> request.addHeader("Accept", type.toString()));
    }

    protected final URI requestUri() {
        return URI.create(this.requestUriString(this.originalOffset()));
    }

    protected String requestUriString(Map<String, ?> offset) {
        return this.urlPath;
    }

    protected Future<Integer> executeRequest(final HttpRequestBase request) {
        final AtomicBoolean completed = new AtomicBoolean(!this.waitToParseResponse());
        FutureCallback<HttpResponse> callback =
                new FutureCallback<HttpResponse>() {

                    public void completed(HttpResponse response) {
                        try {
                            log.trace("Receive:  {}", (Object) request.getRequestLine());
                            HttpOperation.this.successiveConnectionFailures = 0;
                            HttpOperation.this.handleResponse(request, response);
                        } catch (IOException | InterruptedException e) {
                            HttpOperation.this.handleRequestError((HttpUriRequest) request, e);
                        } finally {
                            completed.set(true);
                        }
                    }

                    public void failed(Exception ex) {
                        try {
                            HttpOperation.this.successiveConnectionFailures++;
                            HttpOperation.this.handleConnectionFailure(
                                    (HttpUriRequest) request, ex);
                        } finally {
                            completed.set(true);
                        }
                    }

                    public void cancelled() {
                        try {
                            HttpOperation.this.handleRequestCancellation((HttpUriRequest) request);
                        } finally {
                            completed.set(true);
                        }
                    }
                };
        log.trace("Execute:  {}", (Object) request.getRequestLine());
        final Future future =
                ((HttpOperationContext) this.context)
                        .httpClient()
                        .execute((HttpUriRequest) request, (FutureCallback) callback);
        return new Future<Integer>() {

            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                return future.cancel(mayInterruptIfRunning);
            }

            @Override
            public boolean isCancelled() {
                return future.isCancelled() && completed.get();
            }

            @Override
            public boolean isDone() {
                return future.isDone() && completed.get();
            }

            @Override
            public Integer get() throws InterruptedException, ExecutionException {
                future.get();
                return HttpOperation.this.result().recordCount();
            }

            @Override
            public Integer get(long timeout, TimeUnit unit)
                    throws InterruptedException, ExecutionException, TimeoutException {
                future.get(timeout, unit);
                return HttpOperation.this.result().recordCount();
            }
        };
    }

    protected void handleRequestCancellation(HttpUriRequest request) {
        this.result().cancel();
    }

    protected void handleRequestError(HttpUriRequest request, Exception e) {
        this.result().fail(e);
    }

    protected void handleConnectionFailure(HttpUriRequest request, Exception e) {
        if (this.successiveConnectionFailures
                        <= ((HttpOperationConfig) ((HttpOperationContext) this.context).config())
                                .maxRetries()
                && e instanceof IOException) {
            this.result()
                    .failAndRetryAfter(
                            "Retrying due to: " + e.getMessage(),
                            ((HttpOperationConfig) ((HttpOperationContext) this.context).config())
                                    .retryBackoff()
                                    .toMillis());
        } else {
            this.handleRequestError(request, e);
        }
    }

    protected void handleUnknownMediaType(
            HttpRequestBase request, HttpResponse response, ContentType mediaType) {
        this.result().fail((Exception) new ConnectException("Unknown media type: " + mediaType));
    }

    protected void handleResponse(HttpRequestBase request, HttpResponse response)
            throws IOException, InterruptedException {
        HttpEntity responseEntity = response.getEntity();
        if (responseEntity == null) {
            log.debug("Response entity from {} was null", (Object) request.getRequestLine());
            return;
        }
        StatusLine status = response.getStatusLine();
        int code = status.getStatusCode();
        if (this.isSuccess(code)) {
            log.debug("Success:  {}", (Object) request.getRequestLine());
            log.trace("Response: {}", (Object) response);
            ContentType contentType = this.checkContentType(request, responseEntity);
            HttpResponseParser parser = this.responseParserFor(contentType);
            if (parser == null) {
                this.handleUnknownMediaType(request, response, contentType);
            } else {
                parser.parseResponse(request, responseEntity, this.result());
            }
        } else {
            this.handleResponseFailure(request, response);
        }
    }

    protected void handleResponseFailure(HttpRequestBase request, HttpResponse response)
            throws IOException {
        StatusLine status = response.getStatusLine();
        int code = status.getStatusCode();
        if (this.isAuthorizationFailure(code)) {
            this.result()
                    .failAndRetryAfter(
                            status.getReasonPhrase(),
                            ((HttpOperationConfig) ((HttpOperationContext) this.context).config())
                                    .retryBackoff()
                                    .toMillis());
            this.refreshAuthorization = true;
            log.debug(
                    "Failure:  {} {} from request {}",
                    new Object[] {code, status.getReasonPhrase(), request.getRequestLine()});
        } else if (this.isTimeout(code)) {
            this.result()
                    .failAndRetryAfter(
                            status.getReasonPhrase(),
                            ((HttpOperationConfig) ((HttpOperationContext) this.context).config())
                                    .retryBackoff()
                                    .toMillis());
            this.refreshAuthorization = true;
            log.debug(
                    "Timeout:  {} {} from request {}",
                    new Object[] {code, status.getReasonPhrase(), request.getRequestLine()});
        } else if (this.isRetriable(code)) {
            this.failAndRetryAfter(status.getReasonPhrase(), this.minimumRetryTime(response));
            this.refreshAuthorization = true;
            log.debug(
                    "Retry:    {} {}, retry with delay={} from {}",
                    new Object[] {
                        code, status.getReasonPhrase(), this.delayMillis(), request.getRequestLine()
                    });
        } else {
            this.handleUnexpectedResponseFailure(request, response);
        }
    }

    protected void handleUnexpectedResponseFailure(HttpRequestBase request, HttpResponse response)
            throws IOException {
        StatusLine status = response.getStatusLine();
        int code = status.getStatusCode();
        throw new IOException(
                String.format(
                        "HTTP Response code %d: %s for request %s",
                        code, status.getReasonPhrase(), request.getRequestLine()));
    }

    protected void failAndRetryAfter(String reason, Duration retryAfter) {
        if (retryAfter == null) {
            retryAfter =
                    ((HttpOperationConfig) ((HttpOperationContext) this.context).config())
                            .retryBackoff();
        }
        this.result().failAndRetryAfter(reason, retryAfter.toMillis());
    }

    protected Duration minimumRetryTime(HttpResponse response) {
        Optional<Long> minRetryMillis =
                this.retryHeaders().stream()
                        .filter(Objects::nonNull)
                        .map(name -> response.getFirstHeader(name))
                        .filter(Objects::nonNull)
                        .map(NameValuePair::getValue)
                        .map(this::millisecondsUntil)
                        .min(Long::compareTo);
        return minRetryMillis.isPresent() ? Duration.ofMillis(minRetryMillis.get()) : null;
    }

    protected List<String> retryHeaders() {
        return Collections.singletonList("Retry-After");
    }

    protected long millisecondsUntil(String value) {
        long millis;
        try {
            millis = TimeUnit.SECONDS.toMillis(Long.parseLong(value));
        } catch (NumberFormatException e) {
            Date date = DateUtils.parseDate((String) value);
            millis = date.getTime() - ((HttpOperationContext) this.context).clock().milliseconds();
        }
        return Math.max(0L, millis);
    }

    protected boolean isSuccess(int statusCode) {
        return statusCode >= 200 && statusCode < 300;
    }

    protected boolean isAuthorizationFailure(int statusCode) {
        return statusCode == 401;
    }

    protected boolean isTimeout(int statusCode) {
        return statusCode == 408 || statusCode == 504;
    }

    protected boolean isRetriable(int statusCode) {
        return statusCode == 503 || statusCode == 429;
    }

    protected ContentType checkContentType(HttpRequestBase request, HttpEntity responseEntity)
            throws IOException {
        Header contentType = responseEntity.getContentType();
        if (contentType != null) {
            String value = contentType.getValue();
            try {
                ContentType type = ContentType.parse((String) value);
                if (!this.isSupportedContentType(type)) {
                    throw new IOException(
                            String.format(
                                    "Unsupported content type '%s' for request %s",
                                    type, request.getRequestLine()));
                }
                return type;
            } catch (IllegalArgumentException e) {
                log.debug(
                        "Unexpected content type '{}' for request {}",
                        (Object) value,
                        (Object) request.getRequestLine());
            }
        }
        return this.defaultContentType;
    }

    protected boolean isSupportedContentType(ContentType contentType) {
        String type = contentType.toString();
        return this.allowedContentTypes().stream()
                .anyMatch(it -> it.toString().equalsIgnoreCase(type));
    }

    protected boolean waitToParseResponse() {
        return true;
    }

    protected void resetForRetry() {
        super.resetForRetry();
    }

    protected boolean hasNextPage() {
        return !this.result().nextPageUrls().isEmpty();
    }

    protected HttpResponseParser responseParserFor(ContentType contentType) {
        return this.parsersByContentType.get(contentType.toString().toLowerCase());
    }

    public String description() {
        return String.format(
                "HttpOperation with base URL: %s, entity name: %s, and offset: %s",
                ((HttpOperationContext) this.context).baseUrl(), this.name, this.originalOffset());
    }
}

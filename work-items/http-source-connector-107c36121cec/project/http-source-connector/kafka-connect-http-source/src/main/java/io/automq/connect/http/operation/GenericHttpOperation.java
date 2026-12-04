package io.automq.connect.http.operation;

import io.automq.connect.http.config.HttpRequestMethod;
import io.automq.connect.http.config.HttpSourceConnectorConfig;
import io.automq.connect.operations.Operation;
import io.automq.connect.operations.OperationResult;
import io.automq.connect.operations.http.operation.HttpOperation;
import io.automq.connect.operations.http.operation.HttpResponseParser;

import org.apache.http.HttpEntity;
import org.apache.http.HttpResponse;
import org.apache.http.NameValuePair;
import org.apache.http.StatusLine;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.entity.StringEntity;
import org.apache.http.message.BasicNameValuePair;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class GenericHttpOperation extends HttpOperation<GenericHttpOperationContext> {
    public static final String OFFSET_VARIABLE = "${offset}";
    public static final String ENTITY_VARIABLE = "${entityName}";
    private static final Logger log = LoggerFactory.getLogger(GenericHttpOperation.class);
    private int successiveResponseFailures = 0;
    private final GenericJsonResponseParser responseParser;
    private final Map<String, String> templateVariableValues = new HashMap<String, String>();

    public GenericHttpOperation(
            GenericHttpOperationContext context,
            String entityName,
            Map<String, ?> offset,
            GenericJsonResponseParser responseParser) {
        super(context, entityName, "", offset);
        this.templateVariableValues.put(
                OFFSET_VARIABLE, (String) this.originalOffset().get("offset"));
        this.templateVariableValues.put(ENTITY_VARIABLE, entityName);
        this.responseParser = responseParser;
        if (responseParser != null) {
            this.registerResponseParsers(new HttpResponseParser[] {responseParser});
        }
    }

    public HttpRequestBase createRequest() {
        HttpRequestBase request = this.createBaseRequest();
        this.configureHeaders(request);
        this.configureUri(request);
        this.configureBody(request);
        return request;
    }

    protected HttpRequestBase createBaseRequest() {
        if (((HttpSourceConnectorConfig) ((GenericHttpOperationContext) this.context).config())
                .getHttpRequestMethod()
                .equals((Object) HttpRequestMethod.GET)) {
            return new HttpGet();
        }
        return new HttpPost();
    }

    protected void configureHeaders(HttpRequestBase request) {
        super.configureHeaders(request);
        if (""
                .equals(
                        ((HttpSourceConnectorConfig)
                                        ((GenericHttpOperationContext) this.context).config())
                                .getHttpRequestBody())) {
            request.removeHeaders("Content-Type");
        }
        ((HttpSourceConnectorConfig) ((GenericHttpOperationContext) this.context).config())
                .getParsedHttpRequestHeaders()
                .forEach(arg_0 -> ((HttpRequestBase) request).setHeader(arg_0));
    }

    private void configureUri(HttpRequestBase request) {
        String url =
                GenericHttpOperation.replaceTemplateVariables(
                        ((HttpSourceConnectorConfig)
                                        ((GenericHttpOperationContext) this.context).config())
                                .serviceUrl(),
                        this.templateVariableValues);
        try {
            URIBuilder uriBuilder = new URIBuilder(url);
            if (((HttpSourceConnectorConfig) ((GenericHttpOperationContext) this.context).config())
                    .getHttpRequestMethod()
                    .equals((Object) HttpRequestMethod.GET)) {
                uriBuilder.addParameters(
                        GenericHttpOperation.replaceTemplateVariableInRequestParameterValues(
                                ((HttpSourceConnectorConfig)
                                                ((GenericHttpOperationContext) this.context)
                                                        .config())
                                        .getParsedHttpRequestParameters(),
                                this.templateVariableValues));
            }
            request.setURI(uriBuilder.build());
        } catch (URISyntaxException e) {
            throw new ConnectException("Failed to construct URI", (Throwable) e);
        }
    }

    private void configureBody(HttpRequestBase request) {
        if (((HttpSourceConnectorConfig) ((GenericHttpOperationContext) this.context).config())
                .getHttpRequestMethod()
                .equals((Object) HttpRequestMethod.POST)) {
            String requestBody =
                    GenericHttpOperation.replaceTemplateVariables(
                            ((HttpSourceConnectorConfig)
                                            ((GenericHttpOperationContext) this.context).config())
                                    .getHttpRequestBody(),
                            this.templateVariableValues);
            try {
                ((HttpPost) request).setEntity((HttpEntity) new StringEntity(requestBody));
            } catch (UnsupportedEncodingException e) {
                throw new ConnectException("Failed to set request body", (Throwable) e);
            }
        }
    }

    protected void handleResponse(HttpRequestBase request, HttpResponse response)
            throws IOException, InterruptedException {
        HttpEntity responseEntity = response.getEntity();
        if (responseEntity == null) {
            log.debug("Response entity from {} was null", (Object) request.getRequestLine());
            return;
        }
        StatusLine status = response.getStatusLine();
        int statusCode = status.getStatusCode();
        if (!this.isSuccess(statusCode)) {
            ++this.successiveResponseFailures;
            if (this.successiveResponseFailures
                    > ((HttpSourceConnectorConfig)
                                    ((GenericHttpOperationContext) this.context).config())
                            .maxRetries()) {
                this.result()
                        .fail(
                                (Exception)
                                        new ConnectException(
                                                "Max retries exceeded, "
                                                        + String.format(
                                                                "Last HTTP Response code %d: %s for"
                                                                    + " request %s",
                                                                statusCode,
                                                                status.getReasonPhrase(),
                                                                request.getRequestLine())));
                return;
            }
            this.handleResponseFailure(request, response);
        } else {
            this.successiveResponseFailures = 0;
            log.debug("Success:  {}", (Object) request.getRequestLine());
            this.handleSuccessfulResponse(request, responseEntity);
        }
    }

    protected void handleSuccessfulResponse(HttpRequestBase request, HttpEntity response)
            throws IOException, InterruptedException {
        this.responseParser.parseResponse(
                request, response, (OperationResult<GenericHttpOperationContext>) this.result());
    }

    protected void handleUnexpectedResponseFailure(HttpRequestBase request, HttpResponse response) {
        StatusLine status = response.getStatusLine();
        int statusCode = status.getStatusCode();
        if (!((HttpSourceConnectorConfig) ((GenericHttpOperationContext) this.context).config())
                .getRetryOnStatusCodes()
                .shouldRetry(statusCode)) {
            this.result()
                    .fail(
                            (Exception)
                                    new ConnectException(
                                            "Non-retriable status code received, "
                                                    + String.format(
                                                            "HTTP Response code %d: %s for request"
                                                                + " %s",
                                                            statusCode,
                                                            status.getReasonPhrase(),
                                                            request.getRequestLine())));
        } else {
            this.result()
                    .failAndRetryAfter(
                            "Retrying based on response status code",
                            ((HttpSourceConnectorConfig)
                                            ((GenericHttpOperationContext) this.context).config())
                                    .retryBackoff()
                                    .toMillis());
            log.debug(
                    "Retrying based on response status code: {}: {} for request {}",
                    new Object[] {statusCode, status.getReasonPhrase(), request.getRequestLine()});
        }
    }

    protected void createNextOperations(
            Map<String, ?> offsets, List<Operation<GenericHttpOperationContext>> operations) {
        if (offsets == null) {
            Map<String, Object> initialOffset = new HashMap<String, Object>();
            initialOffset.put(
                    "offset",
                    ((HttpSourceConnectorConfig)
                                    ((GenericHttpOperationContext) this.context).config())
                            .getHttpInitialOffset());
            offsets = initialOffset;
        }
        operations.add(
                (Operation<GenericHttpOperationContext>)
                        new GenericHttpOperation(
                                        (GenericHttpOperationContext) this.context,
                                        this.name,
                                        offsets,
                                        this.responseParser)
                                .setDelay(
                                        ((HttpSourceConnectorConfig)
                                                        ((GenericHttpOperationContext) this.context)
                                                                .config())
                                                .requestInterval()));
    }

    protected void resetForRetry() {
        super.resetForRetry();
    }

    protected Map<String, ?> originalOffset() {
        return super.originalOffset();
    }

    public static String replaceTemplateVariables(
            String templatedValue, Map<String, String> templateVariableValues) {
        for (Map.Entry<String, String> entry : templateVariableValues.entrySet()) {
            templatedValue =
                    templatedValue.replaceAll(Pattern.quote(entry.getKey()), entry.getValue());
        }
        return templatedValue;
    }

    static List<NameValuePair> replaceTemplateVariableInRequestParameterValues(
            List<NameValuePair> requestParameters, Map<String, String> templateVariableValues) {
        return requestParameters.stream()
                .map(
                        param ->
                                new BasicNameValuePair(
                                        param.getName(),
                                        GenericHttpOperation.replaceTemplateVariables(
                                                param.getValue(), templateVariableValues)))
                .collect(Collectors.toList());
    }
}

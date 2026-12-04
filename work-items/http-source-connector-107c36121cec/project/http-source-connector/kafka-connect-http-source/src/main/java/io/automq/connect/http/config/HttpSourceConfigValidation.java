package io.automq.connect.http.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ValueNode;
import com.google.common.collect.ImmutableSet;

import io.automq.connect.http.operation.GenericHttpOperation;
import io.automq.connect.http.operation.GenericHttpOperationContext;
import io.automq.connect.http.operation.GenericJsonResponseParser;
import io.automq.connect.operations.OperationExecutor;
import io.automq.connect.operations.http.client.HttpClientConfig;
import io.automq.connect.operations.http.client.HttpClientFactory;
import io.automq.connect.operations.http.operation.AuthType;
import io.automq.connect.operations.http.operation.OAuthException;
import io.automq.connect.utils.Strings;
import io.automq.connect.utils.collect.Destination;
import io.automq.connect.utils.network.FilteringDnsResolver;
import io.automq.connect.utils.retry.RetriableHttpStatusCodes;
import io.automq.connect.utils.validators.all.ConfigValidation;

import org.apache.http.HttpResponse;
import org.apache.http.StatusLine;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.impl.nio.client.CloseableHttpAsyncClient;
import org.apache.http.nio.client.HttpAsyncClient;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.net.Socket;
import java.net.URL;
import java.net.UnknownHostException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class HttpSourceConfigValidation extends ConfigValidation {
    private static final Logger log = LoggerFactory.getLogger(HttpSourceConfigValidation.class);
    public static final String REQUEST_HEADER_VALIDATION_FAILED =
            "Invalid HTTP request header - one of the provided headers has its name / value missing"
                + " or empty.";
    public static final String FORBIDDEN_HEADER = "Forbidden header name";
    public static final String SENSITIVE_HEADER = "Sensitive header name";
    public static final String REQUEST_PARAMETER_VALIDATION_FAILED =
            "Invalid HTTP request parameter.";
    public static final String URL_VALIDATION_FAILED = "Invalid URL";
    public static final String JSON_POINTER_VALIDATION_FAILED = "Invalid JSON pointer";
    public static final String INITIAL_OFFSET_VALIDATION_FAILED =
            "The initial offset needs to be an integer value when 'http.offset.mode' is set to '"
                    + (Object) ((Object) HttpOffsetMode.SIMPLE_INCREMENTING)
                    + "'.";
    public static final String INITIAL_REQUEST_VALIDATION_FAILED =
            "Failed to successfully execute the initial HTTP request";
    public static final String OAUTH_REQUEST_FAILED =
            "Failed to execute the initial request to fetch the OAuth token";
    public static final String BAD_AUTHENTICATION_CREDENTIALS =
            "Invalid credentials, the connector received a `401 Unauthorized` response status code"
                + " for the initial request.";
    public static final String INVALID_RESPONSE_TYPE =
            "The response is not a valid JSON entity. The connector only supports parsing JSON"
                + " responses currently.";
    public static final String INVALID_PROTOCOL =
            "Invalid protocol. It should be one of 'http' or 'https'.";
    public static final String VALID_POINTER =
            "The pointer should point to a valid JSON value (and not an array, object or null"
                + " value).";
    private static final int SOCKET_CONNECT_TIMEOUT = 10000;
    private static final int HTTP_REQUEST_TIMEOUT = 30;
    private HttpSourceConnectorConfig config;
    private CloseableHttpAsyncClient httpClient;
    private static final Set<String> FORBIDDEN_HEADERS =
            ImmutableSet.<String>builder()
                    .add("accept-charset")
                    .add("accept-encoding")
                    .add("access-control-request-headers")
                    .add("access-control-request-method")
                    .add("connection")
                    .add("content-length")
                    .add("cookie")
                    .add("cookie2")
                    .add("date")
                    .add("dnt")
                    .add("expect")
                    .add("feature-policy")
                    .add("host")
                    .add("keep-alive")
                    .add("origin")
                    .add("referer")
                    .add("te")
                    .add("trailer")
                    .add("trailer-encoding")
                    .add("upgrade")
                    .add("via")
                    .build();
    private static final Set<String> FORBIDDEN_HEADERS_PREFIXES =
            ImmutableSet.of("proxy-", "sec-", "x-forwarded-");

    public HttpSourceConfigValidation(ConfigDef configDef, Map<String, String> connectorConfigs) {
        super(configDef, connectorConfigs, new ConfigValidation.ConfigValidator[0]);
    }

    HttpSourceConfigValidation(
            ConfigDef configDef,
            Map<String, String> connectorConfigs,
            HttpSourceConnectorConfig config) {
        super(configDef, connectorConfigs, new ConfigValidation.ConfigValidator[0]);
        this.config = config;
    }

    public void performValidation() {
        try {
            this.setUpConnectorConfig();
        } catch (ConfigException e) {
            log.info("Individual configs validation failed", (Throwable) e);
            return;
        }
        if (!this.isInitialOffsetAnInteger()) {
            return;
        }
        if (!this.validateUrlIp()) {
            return;
        }
        if (this.config.authType().equals((Object) AuthType.OAUTH2)
                && !this.isValidIp(this.config.oauthTokenUrl(), "oauth2.token.url", this.config)) {
            return;
        }
        if (!this.validateURL()) {
            return;
        }
        if (!this.validateRequestParameters()) {
            return;
        }
        if (!this.validateRequestHeaders()) {
            return;
        }
        try {
            this.validateInitialRequest();
        } catch (IOException | InterruptedException | ExecutionException e) {
            this.recordError(INITIAL_REQUEST_VALIDATION_FAILED, "url");
            log.info(INITIAL_REQUEST_VALIDATION_FAILED, (Throwable) e);
        }
    }

    private boolean validateUrlIp() {
        for (String entity : this.getEntities()) {
            String url = this.getUrlWithTemplateVariablesResolved(entity);
            if (this.isValidIp(url, "url", this.config)) continue;
            return false;
        }
        return true;
    }

    private boolean isValidIp(String url, String configKey, HttpSourceConnectorConfig config) {
        FilteringDnsResolver filteringDnsResolver =
                new FilteringDnsResolver(
                        config.disallowLocalIps(),
                        config.disallowPrivateIps(),
                        config.disallowClassEIps(),
                        config.disallowedCidrRanges(),
                        config.allowedCidrRanges());
        try {
            filteringDnsResolver.resolve(new URL(url).getHost());
        } catch (UnknownHostException e) {
            log.warn(
                    "Could not resolve host for URL specified in config '" + configKey + "'.",
                    (Throwable) e);
        } catch (MalformedURLException e) {
            this.recordError("Invalid URL.", configKey);
            log.info(
                    "Could not resolve host for URL specified in config '" + configKey + "'.",
                    (Throwable) e);
            return false;
        } catch (ConnectException e) {
            log.info(
                    "Could not resolve host for URL specified in config '" + configKey + "'.",
                    (Throwable) e);
            this.recordError(e.getMessage(), configKey);
            return false;
        }
        return true;
    }

    private boolean validateURL() {
        for (String entity : this.getEntities()) {
            String url = this.getUrlWithTemplateVariablesResolved(entity);
            if (this.isValidUrl(url, entity)) continue;
            return false;
        }
        return true;
    }

    private String getUrlWithTemplateVariablesResolved(String entity) {
        HashMap<String, String> templateVariableValues = new HashMap<String, String>();
        templateVariableValues.put("${offset}", this.config.getHttpInitialOffset());
        templateVariableValues.put("${entityName}", entity);
        return GenericHttpOperation.replaceTemplateVariables(
                this.config.serviceUrl(), templateVariableValues);
    }

    /*
     * Enabled aggressive block sorting
     * Enabled unnecessary exception pruning
     * Enabled aggressive exception aggregation
     */
    private boolean isValidUrl(String userUrl, String entity) {
        if (!this.config.proxyHost().isEmpty()) {
            log.info("Proxy is configured, skipping URL validation");
            return true;
        }
        try (Socket socket = new Socket(); ) {
            URL url = new URL(userUrl);
            String host = url.getHost();
            int port = url.getPort();
            String protocol = url.getProtocol();
            if (!protocol.equals("http") && !protocol.equals("https")) {
                this.recordError(INVALID_PROTOCOL, "url");
                log.info(
                        "'"
                                + protocol
                                + "' is not supported by the connector. It should be one of 'http'"
                                + " or 'https'.");
                boolean bl2 = false;
                return bl2;
            }
            if (port == -1) {
                port = url.getDefaultPort();
            }
            socket.connect(new InetSocketAddress(host, port), 10000);
            boolean bl = true;
            return bl;
        } catch (UnknownHostException e) {
            log.warn("Could not resolve host for URL specified in config 'url'.", (Throwable) e);
            return true;
        } catch (IOException e) {
            this.recordError("Invalid URL.", "url");
            if (entity.isEmpty()) {
                log.info("Invalid URL.", (Throwable) e);
                return false;
            }
            log.info("Invalid URL, for entity: " + entity, (Throwable) e);
            return false;
        }
    }

    private boolean validateRequestParameters() {
        String[] requestParameters;
        String httpRequestParameters = this.config.getHttpRequestParameters();
        if (httpRequestParameters.trim().isEmpty()) {
            return true;
        }
        if (!this.config.getHttpRequestMethod().equals((Object) HttpRequestMethod.GET)) {
            log.info(
                    "HTTP request parameters are only applicable when the request method is"
                        + " 'GET'.");
            return true;
        }
        for (String requestParameter :
                requestParameters =
                        httpRequestParameters.split(
                                this.config.getRequestParametersSeparatorPattern())) {
            String[] currParameter =
                    requestParameter.split(
                            HttpSourceConnectorConfig
                                    .HTTP_REQUEST_PARAMETER_NAME_VALUE_SEPARATOR_PATTERN);
            if (currParameter.length == 2
                    && Strings.isNotBlank((String) currParameter[0])
                    && Strings.isNotBlank((String) currParameter[1])) continue;
            this.recordError(
                    "Invalid HTTP request parameter. '"
                            + requestParameter
                            + "' - Parameter name or value is either missing or is empty.",
                    "http.request.parameters");
            log.info(
                    requestParameter + " - Parameter name or value is either missing or is empty.");
            return false;
        }
        return true;
    }

    private boolean validateRequestHeaders() {
        String httpRequestHeaders = this.config.getHttpRequestHeaders();
        String httpRequestSensitiveHeaders = this.config.getHttpRequestSensitiveHeaders().value();
        return this.validateHeaders(httpRequestHeaders, false)
                && this.validateHeaders(httpRequestSensitiveHeaders, true);
    }

    private boolean validateHeaders(String requestHeaders, boolean isSensitiveHeaderConfig) {
        String[] headers;
        if (requestHeaders.trim().isEmpty()) {
            return true;
        }
        Set<String> sensitiveHeaders = this.getSensitiveHeaders();
        boolean sensitiveHeadersValidationEnabled =
                this.config.getSensitiveHeadersValidationEnabled();
        for (String header :
                headers = requestHeaders.split(this.config.getRequestHeadersSeparatorPattern())) {
            String[] currentHeader =
                    header.split(
                            HttpSourceConnectorConfig
                                    .HTTP_REQUEST_HEADER_NAME_VALUE_SEPARATOR_PATTERN);
            if (!this.isValidHeader(currentHeader)) {
                return false;
            }
            if (isSensitiveHeaderConfig
                    || !sensitiveHeadersValidationEnabled
                    || !this.isSensitiveHeader(currentHeader[0], sensitiveHeaders)) continue;
            return false;
        }
        return true;
    }

    public Set<String> getSensitiveHeaders() {
        return new HashSet<String>(this.config.getSensitiveHeadersList());
    }

    private boolean isValidHeader(String[] header) {
        if (header.length != 2
                || !Strings.isNotBlank((String) header[0])
                || !Strings.isNotBlank((String) header[1])) {
            this.recordError(REQUEST_HEADER_VALIDATION_FAILED, "http.request.headers");
            log.info(REQUEST_HEADER_VALIDATION_FAILED);
            return false;
        }
        return this.isHeaderNameAllowed(header[0]);
    }

    private boolean isHeaderNameAllowed(String headerName) {
        block3:
        {
            block2:
            {
                String lowerCaseHeaderName = headerName.toLowerCase();
                if (FORBIDDEN_HEADERS.contains(lowerCaseHeaderName)) break block2;
                if (!FORBIDDEN_HEADERS_PREFIXES.stream().anyMatch(lowerCaseHeaderName::startsWith))
                    break block3;
            }
            this.recordError("Forbidden header name: " + headerName, "http.request.headers");
            log.info("Forbidden header: " + headerName);
            return false;
        }
        return true;
    }

    private boolean isSensitiveHeader(String headerName, Set<String> sensitiveHeaders) {
        String lowerCaseHeader = headerName.toLowerCase();
        if (sensitiveHeaders.contains(lowerCaseHeader)) {
            this.recordError(
                    String.format(
                            "Sensitive header name: %s. Please add this header under Sensitive"
                                + " Headers config.",
                            headerName),
                    "http.request.headers");
            log.info("Sensitive header: " + headerName);
            return true;
        }
        return false;
    }

    private boolean isInitialOffsetAnInteger() {
        String initialOffset = this.config.getHttpInitialOffset();
        if (this.config.getHttpOffsetMode().equals((Object) HttpOffsetMode.SIMPLE_INCREMENTING)) {
            try {
                Integer.parseInt(initialOffset);
                return true;
            } catch (NumberFormatException e) {
                this.recordError(INITIAL_OFFSET_VALIDATION_FAILED, "http.initial.offset");
                log.info(
                        "Initial offset '" + initialOffset + "' is not an integer.", (Throwable) e);
                return false;
            }
        }
        return true;
    }

    private void validateInitialRequest()
            throws ExecutionException, InterruptedException, IOException {
        try {
            this.httpClient = new HttpClientFactory((HttpClientConfig) this.config).createClient();
            this.httpClient.start();
            for (String entity : this.getEntities()) {
                this.validateRequest(entity);
            }
        } catch (Exception e) {
            log.error("Encountered an error validating the initial request: ", (Throwable) e);
            throw e;
        } finally {
            if (this.httpClient != null) {
                this.httpClient.close();
            }
        }
    }

    private GenericHttpOperation createOperation(String entity) {
        HashMap<String, String> sourcePartition = new HashMap<String, String>();
        sourcePartition.put("entity", entity);
        OperationExecutor executor = new OperationExecutor.Builder().build();
        GenericHttpOperationContext operationContext =
                new GenericHttpOperationContext(
                        this.config,
                        this.config.topicName(entity),
                        sourcePartition,
                        (Destination<SourceRecord>) executor.destination(),
                        (HttpAsyncClient) this.httpClient,
                        Time.SYSTEM);
        GenericJsonResponseParser responseParser = new GenericJsonResponseParser(this.config);
        Map<String, String> offset =
                Collections.singletonMap(
                        "offset",
                        ((HttpSourceConnectorConfig) operationContext.config())
                                .getHttpInitialOffset());
        return new GenericHttpOperation(operationContext, entity, offset, responseParser);
    }

    private void validateRequest(String entity)
            throws ExecutionException, InterruptedException, IOException {
        HttpRequestBase request = this.createRequest(entity);
        if (request == null) {
            return;
        }
        HttpResponse response = this.getResponse(request);
        if (response == null) {
            return;
        }
        this.verifyResponse(entity, request, response);
    }

    private HttpRequestBase createRequest(String entity) {
        HttpRequestBase request;
        GenericHttpOperation operation = this.createOperation(entity);
        try {
            request = operation.createRequest();
        } catch (OAuthException e) {
            this.recordOauthError(
                    "Failed to execute the initial request to fetch the OAuth token:"
                            + e.getMessage());
            log.info("Could not create initial HTTP request due to oauth error", (Throwable) e);
            return null;
        } catch (ConnectException e) {
            this.recordError(
                    "Failed to successfully execute the initial HTTP request:" + e.getMessage(),
                    "url");
            log.info("Could not create initial HTTP request.", (Throwable) e);
            return null;
        }
        return request;
    }

    private HttpResponse getResponse(HttpRequestBase request)
            throws ExecutionException, InterruptedException {
        HttpResponse response;
        try {
            response =
                    (HttpResponse)
                            this.httpClient
                                    .execute((HttpUriRequest) request, null)
                                    .get(30L, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            this.recordError("Failed to successfully execute the initial HTTP request.", "url");
            log.info(
                    "The request took too long to complete, hence failing validation.",
                    (Throwable) e);
            return null;
        }
        return response;
    }

    private void verifyResponse(String entity, HttpRequestBase request, HttpResponse response)
            throws IOException {
        RetriableHttpStatusCodes retriableHttpStatusCodes = this.config.getRetryOnStatusCodes();
        StatusLine statusLine = response.getStatusLine();
        int statusCode = statusLine.getStatusCode();
        if (statusCode == 401) {
            this.handleUnauthorizedResponse();
            return;
        }
        if (statusCode >= 200 && statusCode < 300) {
            this.validateDataAndOffsetJsonPointer(response, entity);
            return;
        }
        if (retriableHttpStatusCodes.shouldRetry(statusCode)) {
            log.info(
                    "Received response status code: {} for for initial request for entity: {}",
                    (Object) statusCode,
                    (Object) entity);
            return;
        }
        log.debug(
                "Request: {} Response status: {}",
                (Object) request.getRequestLine(),
                (Object) statusLine);
        this.recordError(
                "Failed to successfully execute the initial HTTP request. Response Status Code: "
                        + statusCode,
                "url");
        if (entity.isEmpty()) {
            log.info(
                    "Failed to successfully execute the initial HTTP request. Response Status Code:"
                        + " {}",
                    (Object) statusCode);
        } else {
            log.info(
                    "Failed to successfully execute the initial HTTP request, for entity: {}."
                        + " Response Status Code: {}",
                    (Object) entity,
                    (Object) statusCode);
        }
    }

    private void handleUnauthorizedResponse() {
        if (this.config.authType().equals((Object) AuthType.BASIC)) {
            this.recordErrors(
                    BAD_AUTHENTICATION_CREDENTIALS,
                    new String[] {"connection.user", "connection.password"});
        } else if (this.config.authType().equals((Object) AuthType.BEARER)) {
            this.recordError(BAD_AUTHENTICATION_CREDENTIALS, "bearer.token");
        } else if (this.config.authType().equals((Object) AuthType.OAUTH2)) {
            this.recordOauthError(BAD_AUTHENTICATION_CREDENTIALS);
        } else {
            this.recordError(BAD_AUTHENTICATION_CREDENTIALS, "auth.type");
        }
        log.info(
                "Invalid credentials, the connector received a `401 Unauthorized` response status"
                    + " code for the initial request. Auth type: "
                        + this.config.authType());
    }

    private void validateDataAndOffsetJsonPointer(HttpResponse response, String entity)
            throws IOException {
        JsonNode rootNode;
        InputStream stream = response.getEntity().getContent();
        ObjectMapper mapper = new ObjectMapper();
        try {
            rootNode = mapper.readTree(stream);
        } catch (IOException e) {
            this.recordError(INVALID_RESPONSE_TYPE, "url");
            log.info(INVALID_RESPONSE_TYPE, (Throwable) e);
            return;
        }
        JsonNode dataNode = rootNode.at(this.config.getHttpResponseDataJsonPointer());
        if (dataNode instanceof MissingNode) {
            this.recordError("Invalid JSON pointer.", "http.response.data.json.pointer");
            if (entity.isEmpty()) {
                log.info(
                        "'"
                                + this.config.getHttpResponseDataJsonPointer()
                                + "' is not a valid response data JSON pointer.");
            } else {
                log.info(
                        "'"
                                + this.config.getHttpResponseDataJsonPointer()
                                + "' is not a valid response data JSON pointer, for entity: "
                                + entity);
            }
            return;
        }
        if (this.config.getHttpOffsetMode().equals((Object) HttpOffsetMode.CHAINING)) {
            this.validateOffsetJsonPointer(dataNode, entity);
        }
    }

    private void validateOffsetJsonPointer(JsonNode dataNode, String entity) {
        if (dataNode instanceof ArrayNode) {
            for (JsonNode nodeInsideData : dataNode) {
                JsonNode offsetNode = nodeInsideData.at(this.config.getHttpOffsetJsonPointer());
                if (this.isOffsetNodeValid(offsetNode, entity)) continue;
                return;
            }
        } else {
            JsonNode offsetNode = dataNode.at(this.config.getHttpOffsetJsonPointer());
            this.isOffsetNodeValid(offsetNode, entity);
        }
    }

    private void recordOauthError(String message) {
        this.recordErrors(
                message,
                new String[] {
                    "oauth2.token.url",
                    "oauth2.client.id",
                    "oauth2.client.secret",
                    "oauth2.token.property",
                    "oauth2.client.mode",
                    "oauth2.client.scope"
                });
    }

    private boolean isOffsetNodeValid(JsonNode offsetNode, String entity) {
        if (!(offsetNode instanceof ValueNode)
                || offsetNode instanceof MissingNode
                || offsetNode instanceof NullNode) {
            this.recordError(
                    "Invalid JSON pointer. The pointer should point to a valid JSON value (and not"
                        + " an array, object or null value).",
                    "http.offset.json.pointer");
            if (entity.isEmpty()) {
                log.info(
                        "'"
                                + this.config.getHttpOffsetJsonPointer()
                                + "' is not a valid offset JSON pointer.");
            } else {
                log.info(
                        "'"
                                + this.config.getHttpOffsetJsonPointer()
                                + "' is not a valid JSON offset pointer, for entity: "
                                + entity);
            }
            return false;
        }
        return true;
    }

    private void setUpConnectorConfig() {
        this.config = new HttpSourceConnectorConfig(this.originals());
    }

    private List<String> getEntities() {
        if (this.config.entityNames().isEmpty()) {
            return Collections.singletonList("");
        }
        return this.config.entityNames();
    }
}

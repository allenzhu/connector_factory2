package io.automq.connect.http.config;

import com.fasterxml.jackson.core.JsonPointer;

import io.automq.connect.operations.OperationConfig;
import io.automq.connect.operations.http.operation.HttpOperationConfig;
import io.automq.connect.operations.rest.RestServiceSourceConnectorConfig;
import io.automq.connect.utils.ConfigKeys;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.retry.RetriableHttpStatusCodes;
import io.automq.connect.utils.validators.Validators;

import org.apache.http.Header;
import org.apache.http.NameValuePair;
import org.apache.http.message.BasicHeader;
import org.apache.http.message.BasicNameValuePair;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

public class HttpSourceConnectorConfig extends RestServiceSourceConnectorConfig {
    private static final String REQUEST_GROUP = "Request";
    private static final String RESPONSE_GROUP = "Response";
    private static final String LIMITS_GROUP = "Limits";
    private static final String RETRIES_GROUP = "Retries";
    private static final String AUTHORIZATION_GROUP = "Authorization";
    private static final String SSL_GROUP = "SSL";
    private static final String PROXY_GROUP = "Proxy";
    private static final String TOPICS_GROUP = "Topics";
    public static final String HTTP_REQUEST_METHOD = "http.request.method";
    public static final String HTTP_REQUEST_HEADERS = "http.request.headers";
    public static final String HTTP_REQUEST_HEADERS_SEPARATOR = "http.request.headers.separator";
    public static final String HTTP_REQUEST_PARAMETERS = "http.request.parameters";
    public static final String HTTP_REQUEST_PARAMETERS_SEPARATOR =
            "http.request.parameters.separator";
    public static final String HTTP_REQUEST_BODY = "http.request.body";
    public static final String HTTP_INITIAL_OFFSET = "http.initial.offset";
    public static final String HTTP_OFFSET_MODE = "http.offset.mode";
    public static final String HTTP_RESPONSE_DATA_JSON_POINTER = "http.response.data.json.pointer";
    public static final String HTTP_OFFSET_JSON_POINTER = "http.offset.json.pointer";
    public static final String USE_HTTP_OFFSET_JSON_POINTER_AS_STRING =
            "use.http.offset.json.pointer.as.string";
    public static final String HTTP_NEXT_PAGE_JSON_POINTER = "http.next.page.json.pointer";
    public static final String RETRY_ON_STATUS_CODES = "retry.on.status.codes";
    public static final String HTTP_REQUEST_HEADER_NAME_VALUE_SEPARATOR = ":";
    public static final String HTTP_REQUEST_HEADER_NAME_VALUE_SEPARATOR_PATTERN =
            Pattern.quote(":");
    public static final String HTTP_REQUEST_PARAMETER_NAME_VALUE_SEPARATOR = "=";
    public static final String HTTP_REQUEST_PARAMETER_NAME_VALUE_SEPARATOR_PATTERN =
            Pattern.quote("=");
    static final Object TOPIC_NAME_PATTERN_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    static final String TOPIC_NAME_PATTERN_DOC =
            "The name of the Kafka topic to publish data to. The value can contain a template"
                + " variable ${entityName} in case a separate Kafka topic should be used for each"
                + " entity; the variable ${entityName} will be replaced with values from the config"
                + " entity.names";
    static final String SERVICE_URL_DISPLAY = "HTTP(S) URL";
    static final String SERVICE_URL_DOC =
            "The HTTP API URL which can be templated with offset and entity information. For"
                + " example: `http://example.com/api/v1/${entityName}/${offset}` where `${offset}`"
                + " will be substituted with the offset generated from the previous request's"
                + " response (or if it's the first request, from http.initial.offset), and"
                + " `${entityName}` will be substituted with values from the config entity.names";
    static final Object ENTITY_NAMES_DEFAULT = Collections.emptyList();
    static final String ENTITY_NAMES_DOC =
            "A list of entities that should be polled. Values from this list will replace the"
                + " template variable ${entityName} in the configs topic.name.pattern, url,"
                + " http.request.parameters, http.request.body. This config doesn't need to be set"
                + " if none of the mentioned configs contain the template variable ${entityName}.";
    static final String HTTP_REQUEST_METHOD_DEFAULT =
            HttpRequestMethod.GET.toString().toLowerCase();
    static final String HTTP_REQUEST_METHOD_DISPLAY = "HTTP Request Method";
    static final String HTTP_REQUEST_METHOD_DOC =
            "HTTP Request Method. Valid options are `get` and `post`.";
    static final String HTTP_REQUEST_HEADERS_SEPARATOR_DEFAULT = "|";
    static final String HTTP_REQUEST_HEADERS_SEPARATOR_DISPLAY = "HTTP Request Headers Separator";
    static final String HTTP_REQUEST_HEADERS_SEPARATOR_DOC =
            "The character that separates multiple distinct headers in the config"
                + " 'http.request.headers'";
    static final String HTTP_REQUEST_HEADERS_DEFAULT = "";
    static final String HTTP_REQUEST_HEADERS_DISPLAY = "HTTP Request Headers";
    static final String HTTP_REQUEST_HEADERS_DOC =
            "HTTP headers to be included in each request. Header names and values should be"
                + " separated by `:`. Distinct headers should be separated by the config value for"
                + " 'http.request.headers.separator' (defaults to `|`). For example:"
                + " `From:abcxyz@confluent.io|Content-Length:348`";
    static final String HTTP_REQUEST_PARAMETERS_SEPARATOR_DEFAULT = "&";
    static final String HTTP_REQUEST_PARAMETERS_SEPARATOR_DISPLAY =
            "HTTP Request Parameters Separator";
    static final String HTTP_REQUEST_PARAMETERS_SEPARATOR_DOC =
            "The character that separates multiple distinct request parameters in the config"
                + " 'http.request.parameters'";
    static final String HTTP_REQUEST_PARAMETERS_DEFAULT = "";
    static final String HTTP_REQUEST_PARAMETERS_DISPLAY = "HTTP Request Parameters";
    static final String HTTP_REQUEST_PARAMETERS_DOC =
            "HTTP parameters to be added to the request. Parameter names and values should be"
                + " separated by `=`. Distinct parameters should be separated by the config value"
                + " for 'http.request.parameters.separator' (defaults to `&`). Parameter values can"
                + " be templated with offset and entity information (for example:"
                + " `entity=${entityName}&search_after=${offset}`) where `${offset}` will be"
                + " substituted with the offset generated from the previous request's response (or"
                + " if it's the first request, from http.initial.offset), and `${entityName}` will"
                + " be substituted with values from the config entity.names. The parameters are"
                + " only set if http.request.method = `get`";
    static final String HTTP_REQUEST_BODY_DEFAULT = "";
    static final String HTTP_REQUEST_BODY_DISPLAY = "HTTP Request Body";
    static final String HTTP_REQUEST_BODY_DOC =
            "The payload to be sent along with the HTTP request. The value can be templated with"
                + " offset and entity information - for example: `{\"entity\": \"${entityName}\","
                + " \"search_after\":\"${offset}\"` where `${offset}` will be substituted with the"
                + " offset generated from the previous request's response (or if it's the first"
                + " request, from http.initial.offset), and `${entityName}` will be substituted"
                + " with values from the config entity.namesThe body is only set if"
                + " http.request.method = `post`";
    static final String HTTP_INITIAL_OFFSET_DEFAULT = "";
    static final String HTTP_INITIAL_OFFSET_DISPLAY = "HTTP Initial Offset";
    static final String HTTP_INITIAL_OFFSET_DOC =
            "The initial offset to be used to generate the first request. This needs to be set if"
                + " either one or more of the configs - url, http.request.parameters or"
                + " http.request.body contain the template variable ${offset}";
    static final String HTTP_OFFSET_MODE_DEFAULT =
            HttpOffsetMode.SIMPLE_INCREMENTING.toString().toLowerCase();
    static final String HTTP_OFFSET_MODE_DISPLAY = "HTTP Offset Mode";
    static final String HTTP_OFFSET_MODE_DOC =
            "This config indicates how offsets are computed and how requests are generated. If set"
                + " to `"
                    + (Object) ((Object) HttpOffsetMode.SIMPLE_INCREMENTING)
                    + "`, the ${offset} used to generate requests is simply the previous offset (or"
                    + " http.initial.offset) incremented by 1 per sourced record. In this mode, "
                    + "http.initial.offsetneeds to be set to an integer value. If set to `"
                    + (Object) ((Object) HttpOffsetMode.CHAINING)
                    + "`, the config http.offset.json.pointer needs to be set, and the offset for a"
                    + " record is set to the value for the configured key in the response data. If"
                    + " the value is `"
                    + (Object) ((Object) HttpOffsetMode.CURSOR_PAGINATION)
                    + "`, then the config http.next.page.json.pointer needs to be set and the"
                    + " offset for the last record in each page will be set to the next page"
                    + " value.";
    static final String HTTP_RESPONSE_DATA_JSON_POINTER_DEFAULT = "";
    static final String HTTP_RESPONSE_DATA_JSON_POINTER_DISPLAY = "HTTP Response Data JSON Pointer";
    static final String HTTP_RESPONSE_DATA_JSON_POINTER_DOC =
            "The JSON Pointer to the entity in the JSON response containing the actual data that"
                + " should be written to Kafka as records. The entity can be an array (multiple"
                + " records in a single response) or an object / scalar value (single record).";
    static final String HTTP_OFFSET_JSON_POINTER_DEFAULT = "";
    static final String HTTP_OFFSET_JSON_POINTER_DISPLAY = "HTTP Offset JSON Pointer";
    static final String HTTP_OFFSET_JSON_POINTER_DOC =
            "The JSON Pointer to the value in each record that corresponds to the offset for that"
                + " record (it is relative to http.response.data.json.pointer). The offset will be"
                + " available to the subsequent request as ${offset} and it will also be used for"
                + " checkpointing and recovery in case of connector failures or restarts. This"
                + " config should only be set if http.offset.mode is set to `"
                    + (Object) ((Object) HttpOffsetMode.CHAINING)
                    + "`.";
    static final Boolean USE_HTTP_OFFSET_JSON_POINTER_AS_STRING_DEFAULT = true;
    static final String USE_HTTP_OFFSET_JSON_POINTER_AS_STRING_DISPLAY =
            "Use HTTP Offset JSON Pointer as String";
    static final String USE_HTTP_OFFSET_JSON_POINTER_AS_STRING_DOC =
            "By default the value of 'http.response.data.json.pointer' will be converted to string"
                + " before using it as offset. Turn this to false if this conversion is not"
                + " needed.";
    static final String HTTP_NEXT_PAGE_JSON_POINTER_DEFAULT = "";
    static final String HTTP_NEXT_PAGE_JSON_POINTER_DISPLAY = "HTTP Next Page JSON Pointer";
    static final String HTTP_NEXT_PAGE_JSON_POINTER_DOC =
            "The JSON pointer to the value in the response which corresponds to the next page"
                + " reference (either a page token, a full URL or a URL fragment). This will be"
                + " stored as the offset and will be available to the subsequent request via the"
                + " template variable ${offset}. This config should only be set if http.offset.mode"
                + " is set to `"
                    + (Object) ((Object) HttpOffsetMode.CURSOR_PAGINATION)
                    + "`.";
    static final String RETRY_ON_STATUS_CODES_DEFAULT = "400-";
    static final String RETRY_ON_STATUS_CODES_DISPLAY = "HTTP Status Codes to retry on";
    static final String RETRY_ON_STATUS_CODES_DOC =
            "The HTTP error codes to retry on. Comma-separated list of codes or range of codes to"
                + " retry on. Ranges are specified with start and optional end code. Range"
                + " boundaries are inclusive. For instance, 400- includes all codes greater than or"
                + " equal to 400. 400-500 includes codes from 400 to 500, including 500. Multiple"
                + " ranges and single codes can be specified together to achieve fine-grained"
                + " control over retry behavior. For example, 404,408,500- will retry on 404 NOT"
                + " FOUND, 408 REQUEST TIMEOUT, and all 5xx error codes. Note that some status"
                + " codes will always be retried, such as unauthorized, timeouts and too many"
                + " requests";
    static final String REQUEST_INTERVAL_DISPLAY = "Request Interval (millis)";
    static final String REQUEST_INTERVAL_DOC =
            "The time in milliseconds to wait between consecutive requests.";
    public static final String HTTP_REQUEST_SENSITIVE_HEADERS = "http.request.sensitive.headers";
    private static final String HTTP_REQUEST_SENSITIVE_HEADERS_DOC =
            "Sensitive HTTP headers (eg: credentials) to be included in all requests. Individual"
                + " headers should be separated by the ``header.separator``";
    private static final String HTTP_REQUEST_SENSITIVE_HEADERS_DISPLAY = "sensitive headers";
    public static final String HTTP_REQUEST_SENSITIVE_HEADERS_DEFAULT = "";
    public static final String SENSITIVE_HEADERS_VALIDATION_ENABLED =
            "sensitive.headers.validation.enabled";
    private static final String SENSITIVE_HEADERS_VALIDATION_ENABLED_DEFAULT = "true";
    private static final String SENSITIVE_HEADERS_VALIDATION_ENABLED_DOC =
            "Whether to enable validation for Sensitive headers";
    private static final String SENSITIVE_HEADERS_VALIDATION_ENABLED_DISPLAY =
            "Sensitive Headers Validation Enabled";
    public static final String SENSITIVE_HEADERS_LIST = "sensitive.headers.list";
    private static final String SENSITIVE_HEADERS_LIST_DEFAULT = "authorization";
    private static final String SENSITIVE_HEADERS_LIST_DOC = "Sensitive Headers Blacklist";
    private static final String SENSITIVE_HEADERS_LIST_DISPLAY = "Sensitive Headers Blacklist";
    private final HttpRequestMethod httpRequestMethod =
            HttpRequestMethod.valueOf(this.getString("http.request.method").toUpperCase());
    private final String httpRequestHeaders = this.getString("http.request.headers");
    private final Password httpRequestSensitiveHeaders =
            this.getPassword("http.request.sensitive.headers");
    private final List<String> sensitiveHeadersList;
    private final boolean sensitiveHeadersValidationEnabled;
    private final String httpRequestParameters = this.getString("http.request.parameters");
    private final String httpRequestBody = this.getString("http.request.body");
    private final String httpInitialOffset = this.getString("http.initial.offset");
    private final HttpOffsetMode httpOffsetMode =
            HttpOffsetMode.valueOf(this.getString("http.offset.mode").toUpperCase());
    private final String httpResponseDataJsonPointer =
            this.getString("http.response.data.json.pointer");
    private final String httpOffsetJsonPointer = this.getString("http.offset.json.pointer");
    private final boolean useHttpOffsetJsonPointerAsString =
            this.getBoolean("use.http.offset.json.pointer.as.string");
    private final String httpNextPageJsonPointer = this.getString("http.next.page.json.pointer");
    private final RetriableHttpStatusCodes retryOnStatusCodes =
            RetriableHttpStatusCodes.fromString((String) this.getString("retry.on.status.codes"));
    private final String requestHeadersSeparatorPattern =
            Pattern.quote(this.getString("http.request.headers.separator"));
    private final String requestParametersSeparatorPattern =
            Pattern.quote(this.getString("http.request.parameters.separator"));

    public HttpSourceConnectorConfig(Map<?, ?> originals) {
        super(HttpSourceConnectorConfig.config().toConfigDef(), originals);
        this.sensitiveHeadersList = this.getList(SENSITIVE_HEADERS_LIST);
        this.sensitiveHeadersValidationEnabled =
                this.getBoolean(SENSITIVE_HEADERS_VALIDATION_ENABLED);
    }

    public static ConfigKeys config() {
        ConfigKeys keys = new ConfigKeys();
        RestServiceSourceConnectorConfig.addTopicNamePattern(
                (ConfigKeys) keys, (String) TOPICS_GROUP);
        keys.get("topic.name.pattern")
                .defaultValue(TOPIC_NAME_PATTERN_DEFAULT)
                .documentation(TOPIC_NAME_PATTERN_DOC);
        HttpOperationConfig.addServiceUrl((ConfigKeys) keys, (String) REQUEST_GROUP);
        keys.get("url")
                .documentation(SERVICE_URL_DOC)
                .displayName(SERVICE_URL_DISPLAY)
                .validator(null);
        keys.define(HTTP_REQUEST_METHOD, ConfigDef.Type.STRING)
                .defaultValue((Object) HTTP_REQUEST_METHOD_DEFAULT)
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.HIGH)
                .documentation(HTTP_REQUEST_METHOD_DOC)
                .recommender(
                        Recommenders.enumValues(HttpRequestMethod.class, new HttpRequestMethod[0]))
                .validator(
                        (ConfigDef.Validator)
                                Validators.oneStringOf(
                                        HttpRequestMethod.getValidMethods(), (boolean) false))
                .displayName(HTTP_REQUEST_METHOD_DISPLAY);
        HttpOperationConfig.addEntities((ConfigKeys) keys, (String) REQUEST_GROUP);
        keys.get("entity.names").defaultValue(ENTITY_NAMES_DEFAULT).documentation(ENTITY_NAMES_DOC);
        keys.define(HTTP_REQUEST_HEADERS, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.MEDIUM)
                .documentation(HTTP_REQUEST_HEADERS_DOC)
                .displayName(HTTP_REQUEST_HEADERS_DISPLAY);
        keys.define(HTTP_REQUEST_SENSITIVE_HEADERS, ConfigDef.Type.PASSWORD)
                .defaultValue((Object) "")
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.MEDIUM)
                .documentation(HTTP_REQUEST_SENSITIVE_HEADERS_DOC)
                .displayName(HTTP_REQUEST_SENSITIVE_HEADERS_DISPLAY);
        keys.define(SENSITIVE_HEADERS_LIST, ConfigDef.Type.LIST)
                .defaultValue((Object) SENSITIVE_HEADERS_LIST_DEFAULT)
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.MEDIUM)
                .documentation("Sensitive Headers Blacklist")
                .displayName("Sensitive Headers Blacklist");
        keys.define(SENSITIVE_HEADERS_VALIDATION_ENABLED, ConfigDef.Type.BOOLEAN)
                .defaultValue((Object) SENSITIVE_HEADERS_VALIDATION_ENABLED_DEFAULT)
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.MEDIUM)
                .documentation(SENSITIVE_HEADERS_VALIDATION_ENABLED_DOC)
                .displayName(SENSITIVE_HEADERS_VALIDATION_ENABLED_DISPLAY);
        keys.define(HTTP_REQUEST_HEADERS_SEPARATOR, ConfigDef.Type.STRING)
                .defaultValue((Object) HTTP_REQUEST_HEADERS_SEPARATOR_DEFAULT)
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.MEDIUM)
                .documentation(HTTP_REQUEST_HEADERS_SEPARATOR_DOC)
                .displayName(HTTP_REQUEST_HEADERS_SEPARATOR_DISPLAY);
        keys.define(HTTP_REQUEST_PARAMETERS, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.MEDIUM)
                .documentation(HTTP_REQUEST_PARAMETERS_DOC)
                .displayName(HTTP_REQUEST_PARAMETERS_DISPLAY);
        keys.define(HTTP_REQUEST_PARAMETERS_SEPARATOR, ConfigDef.Type.STRING)
                .defaultValue((Object) HTTP_REQUEST_PARAMETERS_SEPARATOR_DEFAULT)
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.MEDIUM)
                .documentation(HTTP_REQUEST_PARAMETERS_SEPARATOR_DOC)
                .displayName(HTTP_REQUEST_PARAMETERS_SEPARATOR_DISPLAY);
        keys.define(HTTP_REQUEST_BODY, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.MEDIUM)
                .documentation(HTTP_REQUEST_BODY_DOC)
                .displayName(HTTP_REQUEST_BODY_DISPLAY);
        keys.define(HTTP_INITIAL_OFFSET, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.HIGH)
                .documentation(HTTP_INITIAL_OFFSET_DOC)
                .displayName(HTTP_INITIAL_OFFSET_DISPLAY);
        keys.define(HTTP_OFFSET_MODE, ConfigDef.Type.STRING)
                .defaultValue((Object) HTTP_OFFSET_MODE_DEFAULT)
                .group(REQUEST_GROUP)
                .importance(ConfigDef.Importance.HIGH)
                .documentation(HTTP_OFFSET_MODE_DOC)
                .recommender(Recommenders.enumValues(HttpOffsetMode.class, new HttpOffsetMode[0]))
                .validator(
                        (ConfigDef.Validator)
                                Validators.oneStringOf(
                                        HttpOffsetMode.getValidModes(), (boolean) false))
                .displayName(HTTP_OFFSET_MODE_DISPLAY);
        HttpOperationConfig.addIpRestrictionConfigs((ConfigKeys) keys, (String) REQUEST_GROUP);
        JsonPointerValidator jsonPointerValidator = new JsonPointerValidator();
        keys.define(HTTP_RESPONSE_DATA_JSON_POINTER, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .group(RESPONSE_GROUP)
                .importance(ConfigDef.Importance.HIGH)
                .documentation(HTTP_RESPONSE_DATA_JSON_POINTER_DOC)
                .validator((ConfigDef.Validator) jsonPointerValidator)
                .displayName(HTTP_RESPONSE_DATA_JSON_POINTER_DISPLAY);
        keys.define(HTTP_OFFSET_JSON_POINTER, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .group(RESPONSE_GROUP)
                .importance(ConfigDef.Importance.HIGH)
                .documentation(HTTP_OFFSET_JSON_POINTER_DOC)
                .validator((ConfigDef.Validator) jsonPointerValidator)
                .displayName(HTTP_OFFSET_JSON_POINTER_DISPLAY);
        keys.define(USE_HTTP_OFFSET_JSON_POINTER_AS_STRING, ConfigDef.Type.BOOLEAN)
                .defaultValue((Object) USE_HTTP_OFFSET_JSON_POINTER_AS_STRING_DEFAULT)
                .group(RESPONSE_GROUP)
                .importance(ConfigDef.Importance.HIGH)
                .documentation(USE_HTTP_OFFSET_JSON_POINTER_AS_STRING_DOC)
                .displayName(USE_HTTP_OFFSET_JSON_POINTER_AS_STRING_DISPLAY);
        keys.define(HTTP_NEXT_PAGE_JSON_POINTER, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .group(RESPONSE_GROUP)
                .importance(ConfigDef.Importance.HIGH)
                .documentation(HTTP_NEXT_PAGE_JSON_POINTER_DOC)
                .validator((ConfigDef.Validator) jsonPointerValidator)
                .displayName(HTTP_NEXT_PAGE_JSON_POINTER_DISPLAY);
        OperationConfig.addRetries((ConfigKeys) keys, (String) RETRIES_GROUP);
        keys.define(RETRY_ON_STATUS_CODES, ConfigDef.Type.STRING)
                .defaultValue((Object) RETRY_ON_STATUS_CODES_DEFAULT)
                .group(RETRIES_GROUP)
                .importance(ConfigDef.Importance.MEDIUM)
                .documentation(RETRY_ON_STATUS_CODES_DOC)
                .validator((ConfigDef.Validator) new RetryOnCodesValidator())
                .displayName(RETRY_ON_STATUS_CODES_DISPLAY);
        OperationConfig.addLimits((ConfigKeys) keys, (String) LIMITS_GROUP);
        keys.get("request.interval.ms")
                .displayName(REQUEST_INTERVAL_DISPLAY)
                .documentation(REQUEST_INTERVAL_DOC);
        keys.get("max.in.flight.requests").internal(true);
        keys.remove("max.batch.size");
        keys.remove("max.poll.interval.ms");
        HttpOperationConfig.addAuthorization((ConfigKeys) keys, (String) AUTHORIZATION_GROUP);
        HttpOperationConfig.addSslSupport((ConfigKeys) keys, (String) SSL_GROUP);
        HttpOperationConfig.addProxy((ConfigKeys) keys, (String) PROXY_GROUP);
        return keys;
    }

    public HttpRequestMethod getHttpRequestMethod() {
        return this.httpRequestMethod;
    }

    public String getHttpRequestHeaders() {
        return this.httpRequestHeaders;
    }

    public Password getHttpRequestSensitiveHeaders() {
        return this.httpRequestSensitiveHeaders;
    }

    public List<String> getSensitiveHeadersList() {
        return this.sensitiveHeadersList;
    }

    public boolean getSensitiveHeadersValidationEnabled() {
        return this.sensitiveHeadersValidationEnabled;
    }

    public String getHttpRequestParameters() {
        return this.httpRequestParameters;
    }

    public List<Header> getParsedHttpRequestHeaders() {
        String headerValue;
        String headerName;
        String[] split;
        HashMap<String, BasicHeader> headers = new HashMap<String, BasicHeader>();
        for (String header : this.httpRequestHeaders.split(this.requestHeadersSeparatorPattern)) {
            if (!header.contains(HTTP_REQUEST_HEADER_NAME_VALUE_SEPARATOR)) continue;
            split = header.split(HTTP_REQUEST_HEADER_NAME_VALUE_SEPARATOR_PATTERN, 2);
            headerName = split[0].trim();
            headerValue = split[1].trim();
            headers.put(headerName, new BasicHeader(headerName, headerValue));
        }
        for (String header :
                this.httpRequestSensitiveHeaders
                        .value()
                        .split(this.requestHeadersSeparatorPattern)) {
            if (!header.contains(HTTP_REQUEST_HEADER_NAME_VALUE_SEPARATOR)) continue;
            split = header.split(HTTP_REQUEST_HEADER_NAME_VALUE_SEPARATOR_PATTERN, 2);
            headerName = split[0].trim();
            headerValue = split[1].trim();
            headers.put(headerName, new BasicHeader(headerName, headerValue));
        }
        return new ArrayList<Header>(headers.values());
    }

    public List<NameValuePair> getParsedHttpRequestParameters() {
        ArrayList<NameValuePair> params = new ArrayList<NameValuePair>();
        for (String param :
                this.httpRequestParameters.split(this.requestParametersSeparatorPattern)) {
            if (!param.contains(HTTP_REQUEST_PARAMETER_NAME_VALUE_SEPARATOR)) continue;
            String[] split = param.split(HTTP_REQUEST_PARAMETER_NAME_VALUE_SEPARATOR_PATTERN, 2);
            params.add((NameValuePair) new BasicNameValuePair(split[0].trim(), split[1].trim()));
        }
        return params;
    }

    public String getHttpRequestBody() {
        return this.httpRequestBody;
    }

    public String getHttpInitialOffset() {
        return this.httpInitialOffset;
    }

    public HttpOffsetMode getHttpOffsetMode() {
        return this.httpOffsetMode;
    }

    public String getHttpResponseDataJsonPointer() {
        return this.httpResponseDataJsonPointer;
    }

    public String getHttpOffsetJsonPointer() {
        return this.httpOffsetJsonPointer;
    }

    public boolean useHttpOffsetJsonPointerAsString() {
        return this.useHttpOffsetJsonPointerAsString;
    }

    public String getHttpNextPageJsonPointer() {
        return this.httpNextPageJsonPointer;
    }

    public RetriableHttpStatusCodes getRetryOnStatusCodes() {
        return this.retryOnStatusCodes;
    }

    public String getRequestHeadersSeparatorPattern() {
        return this.requestHeadersSeparatorPattern;
    }

    public String getRequestParametersSeparatorPattern() {
        return this.requestParametersSeparatorPattern;
    }

    public static void main(String[] args) {
        System.out.println(HttpSourceConnectorConfig.config().toConfigDef().toEnrichedRst());
    }

    private static final class JsonPointerValidator implements ConfigDef.Validator {
        private JsonPointerValidator() {}

        public void ensureValid(String name, Object value) {
            try {
                JsonPointer.compile((String) ((String) value));
            } catch (IllegalArgumentException e) {
                throw new ConfigException(name, value, e.getMessage());
            }
        }
    }

    private static final class RetryOnCodesValidator implements ConfigDef.Validator {
        private RetryOnCodesValidator() {}

        public void ensureValid(String name, Object value) {
            try {
                RetriableHttpStatusCodes.fromString((String) ((String) value));
            } catch (Exception e) {
                throw new ConfigException(name, value, e.getMessage());
            }
        }
    }
}

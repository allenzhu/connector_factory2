package io.automq.connect.http.config;

import io.automq.connect.formatter.json.JsonFormatterConfig;
import io.automq.connect.http.TemplateUrlUtils;
import io.automq.connect.http.writer.SignatureAlgorithm;
import io.automq.connect.reporter.ReporterConfig;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.retry.RetriableHttpStatusCodes;
import io.automq.connect.utils.validators.Validators;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.json.DecimalFormat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.MalformedURLException;
import java.net.URL;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;

public class HttpSinkConfig extends AbstractConfig {
    private static final Logger log = LoggerFactory.getLogger(HttpSinkConfig.class);
    private final String httpApiUrl = this.getString("http.api.url");
    private final RequestMethod requestMethod;
    private final BehaviorOnNullValues behaviorOnNullValues;
    private final BehaviorOnError behaviorOnError;
    private final int maxRetries = this.getInt("max.retries");
    private final int retryBackoffMs = this.getInt("retry.backoff.ms");
    private final int connectTimeoutMs = this.getInt("http.connect.timeout.ms");
    private final int requestTimeoutMs = this.getInt("http.request.timeout.ms");
    private final String headers;
    private final String headerSeparator;
    private final Map<Pattern, String> regexReplacements;
    private final RecordFormat requestBodyFormat;
    private final boolean batchJsonAsArray;
    private final String batchKeyPattern;
    private final String batchPrefix;
    private final String batchSuffix;
    private final String batchSeparator;
    private final String batchSeparatorWithTypo;
    private final int batchMaxSize;
    private final String proxyHost;
    private final int proxyPort;
    private final String proxyUser;
    private final Password proxyPassword;
    private final AuthType authType;
    private final String authUsername;
    private final Password authPassword;
    private final String oauthTokenUrl;
    private final String oauthClientId;
    private final Password oauthClientSecret;
    private final String oauthTokenProperty;
    private final String oauthClientScope;
    private final String oauthSecretsEncoding;
    private final String oauthClientHeaders;
    private final String oauthClientHeaderSeparator;
    private final boolean shouldAddOauth2Jwt;
    private final String oauthJwtKeystorePath;
    private final String oauthJwtKeystorePassword;
    private final String oauthJwtKeyStoreType;
    private final String oauthJwtClaimset;
    private final String oauthJwtSignatureAlgorithm;
    private final RetriableHttpStatusCodes retriableHttpStatusCodes;
    private final ReportErrorAs reportErrorAs;
    private final boolean disallowLocalIps;
    private final boolean disallowPrivateIps;
    private final boolean disallowClassEIps;
    private final List<String> disallowCidrRanges;
    private final List<String> allowCidrRanges;
    private final boolean sendDeleteInOrder;
    public static final String HTTP_API_URL = "http.api.url";
    private static final String HTTP_API_URL_DOC = "HTTP API URL.";
    private static final String HTTP_API_URL_DISPLAY = "HTTP URL";
    public static final String REQUEST_METHOD = "request.method";
    private static final String REQUEST_METHOD_DOC =
            "HTTP Request Method. Valid options are ``put``, ``post`` or ``patch``.";
    private static final String REQUEST_METHOD_DISPLAY = "Request Method";
    public static final String REQUEST_METHOD_DEFAULT = RequestMethod.POST.toString().toLowerCase();
    public static final String BEHAVIOR_ON_NULL_VALUES = "behavior.on.null.values";
    private static final String BEHAVIOR_ON_NULL_VALUES_DOC =
            "How to handle records with a non-null key and a null value (i.e. Kafka tombstone"
                    + " records). Valid options are ``ignore``, ``delete``, ``log`` and ``fail``.";
    private static final String BEHAVIOR_ON_NULL_VALUES_DISPLAY =
            "Behavior for null valued records";
    private static final String BEHAVIOR_ON_NULL_VALUES_DEFAULT =
            BehaviorOnNullValues.IGNORE.toString().toLowerCase();
    public static final String BEHAVIOR_ON_ERROR = "behavior.on.error";
    private static final String BEHAVIOR_ON_ERROR_DEFAULT =
            BehaviorOnError.FAIL.name().toLowerCase();
    private static final String BEHAVIOR_ON_ERROR_DOC =
            "Error handling behavior setting for handling response from HTTP requests. Must be"
                    + " configured to one of the following:\n"
                    + "``fail``\n"
                    + "Stops the connector when an error occurs.\n"
                    + "``ignore``\n"
                    + "Continues to process next set of records. when error occurs.\n"
                    + "``log``\n"
                    + "Logs the error message when error occurs and continues to process next set of"
                    + " records, available in ``${connector-name}-error`` topic";
    private static final String BEHAVIOR_ON_ERRORS_DISPLAY = "Behavior On Errors";
    public static final String HEADERS = "headers";
    private static final String HEADERS_DOC =
            "HTTP headers to be included in all requests. Individual headers should be separated by"
                    + " the ``header.separator``";
    private static final String HEADERS_DISPLAY = "headers";
    public static final String HEADERS_DEFAULT = "";
    public static final String HEADER_SEPARATOR = "header.separator";
    private static final String HEADER_SEPARATOR_DOC =
            "Separator character used in headers property.";
    private static final String HEADER_SEPARATOR_DISPLAY = "header separator";
    public static final String HEADER_SEPARATOR_DEFAULT = "|";
    public static final String REGEX_PATTERNS = "regex.patterns";
    private static final String REGEX_PATTERNS_DOC =
            "Regular expression patterns used for replacements in the message sent to the HTTP"
                    + " service. Multiple regular expression patterns can be specified, but must be"
                    + " separated by ``regex.separator``";
    private static final String REGEX_PATTERNS_DISPLAY = "regex patterns";
    public static final String REGEX_PATTERNS_DEFAULT = "";
    public static final String REGEX_REPLACEMENTS = "regex.replacements";
    private static final String REGEX_REPLACEMENTS_DOC =
            "Regex replacements to use with the patterns in ``regex.patterns``.  Multiple"
                    + " replacements can be specified, but must be separated by ``regex.separator``."
                    + " ``${key}`` and ``${topic}`` can be used here.";
    private static final String REGEX_REPLACEMENTS_DISPLAY = "regex replacements";
    public static final String REGEX_REPLACEMENTS_DEFAULT = "";
    public static final String REGEX_SEPARATOR = "regex.separator";
    private static final String REGEX_SEPARATOR_DOC =
            "Separator character used in ``regex.patterns`` and ``regex.replacements`` property.";
    private static final String REGEX_SEPARATOR_DISPLAY = "regex separator";
    public static final String REGEX_SEPARATOR_DEFAULT = "~";
    public static final String REQUEST_BODY_FORMAT = "request.body.format";
    private static final String REQUEST_BODY_FORMAT_DOC =
            "Used to produce request body in either JSON or String format";
    private static final String REQUEST_BODY_FORMAT_DISPLAY = "Request Body Format";
    public static final String REQUEST_BODY_FORMAT_DEFAULT = RecordFormat.STRING.toString();
    public static final String JSON_DECIMAL_FORMAT = "json.decimal.format";
    private static final String JSON_DECIMAL_FORMAT_DOC =
            "Specify the Request Body JSON serialization format for Connect DECIMAL logical type"
                    + " values with two allowed literals:\n"
                    + "BASE64 to serialize DECIMAL logical types as base64 encoded binary data and\n"
                    + "NUMERIC to serialize Connect DECIMAL logical type values in JSON Request Body as"
                    + " a number representing the decimal value. Applicable when `request.body.format`"
                    + " is `json`";
    private static final String JSON_DECIMAL_FORMAT_DISPLAY = "Json Decimal Format";
    public static final String JSON_DECIMAL_FORMAT_DEFAULT = DecimalFormat.BASE64.name();
    public static final String MAX_RETRIES = "max.retries";
    public static final int MAX_RETRIES_DEFAULT = 5;
    private static final String MAX_RETRIES_DOC =
            "The maximum number of times to retry on errors before failing the task.";
    private static final String MAX_RETRIES_DISPLAY = "Maximum Retries";
    public static final String RETRY_BACKOFF_MS = "retry.backoff.ms";
    public static final int RETRY_BACKOFF_MS_DEFAULT =
            Math.toIntExact(TimeUnit.SECONDS.toMillis(3L));
    private static final String RETRY_BACKOFF_MS_DOC =
            "The time in milliseconds to wait following an error before a retry attempt is made.";
    private static final String RETRY_BACKOFF_MS_DISPLAY = "Retry Backoff (millis)";
    public static final String RETRY_ON_CODES = "retry.on.status.codes";
    public static final String RETRY_ON_CODES_DEFAULT = "400-";
    private static final String RETRY_ON_CODES_DOC =
            "The HTTP error codes to retry on. Comma-separated list of codes or range of codes to"
                    + " retry on. Ranges are specified with start and optional end code. Range"
                    + " boundaries are inclusive. For instance, '400-' includes all codes greater than"
                    + " or equal to 400. '400-500' includes codes from 400 to 500, including 500."
                    + " Multiple ranges and single codes can be specified together to achieve fine"
                    + " grained control over retry behavior. For example, '404,408,500-' will retry on"
                    + " 404 NOT FOUND, 408 REQUEST TIMEOUT, and all 5xx error codes";
    private static final String RETRY_ON_CODES_DISPLAY = "Retry On Codes";
    public static final String BATCH_JSON_AS_ARRAY = "batch.json.as.array";
    public static final boolean BATCH_JSON_AS_ARRAY_DEFAULT = true;
    public static final String BATCH_JSON_AS_ARRAY_DOC =
            "Send individual messages in a JSON array.";
    public static final String BATCH_JSON_AS_ARRAY_DISPLAY = "JSON as arrays";
    public static final String BATCH_KEY_PATTERN = "batch.key.pattern";
    public static final String BATCH_KEY_PATTERN_DEFAULT = "someKey";
    private static final String BATCH_KEY_PATTERN_DOC =
            "Pattern used to build the key for a given batch. ``${key}`` and ``${topic}`` can be"
                    + " used to include message attributes here.";
    private static final String BATCH_KEY_PATTERN_DISPLAY = "Batch key pattern";
    public static final String BATCH_MAX_SIZE = "batch.max.size";
    public static final int BATCH_MAX_SIZE_DEFAULT = 1;
    private static final String BATCH_MAX_SIZE_DOC =
            "The number of records accumulated in a batch before the HTTP API is invoked.";
    private static final String BATCH_MAX_SIZE_DISPLAY = "Maximum batch size";
    public static final String BATCH_PREFIX = "batch.prefix";
    public static final String BATCH_PREFIX_DEFAULT = "";
    private static final String BATCH_PREFIX_DOC =
            "Prefix added to record batches. This is applied once at the beginning of the batch of"
                    + " records.";
    private static final String BATCH_PREFIX_DISPLAY = "Batch prefix";
    public static final String BATCH_SUFFIX = "batch.suffix";
    public static final String BATCH_SUFFIX_DEFAULT = "";
    private static final String BATCH_SUFFIX_DOC =
            "Suffix added to record batches. This is applied once at the end of the batch of"
                    + " records.";
    private static final String BATCH_SUFFIX_DISPLAY = "Batch suffix";
    public static final String BATCH_SEPARATOR = "batch.separator";
    public static final String BATCH_SEPARATOR_DEFAULT = ",";
    private static final String BATCH_SEPARATOR_DOC = "Separator for records in a batch.";
    private static final String BATCH_SEPARATOR_DISPLAY = "Batch separator";
    public static final String BATCH_SEPARATOR_WITH_TYPO = "batch.seperator";
    public static final String PROXY_HOST = "http.proxy.host";
    public static final String PROXY_HOST_DEFAULT = "";
    public static final String PROXY_HOST_DOC = "The host or ip of the http proxy.";
    public static final String PROXY_HOST_DISPLAY = "Proxy host";
    public static final String PROXY_PORT = "http.proxy.port";
    public static final int PROXY_PORT_DEFAULT = 0;
    public static final String PROXY_PORT_DOC = "The port number of the http proxy.";
    public static final String PROXY_PORT_DISPLAY = "Proxy port";
    public static final String PROXY_USER = "http.proxy.user";
    public static final String PROXY_USER_DEFAULT = "";
    public static final String PROXY_USER_DOC =
            "The username to be used when authenticating with the http proxy.";
    public static final String PROXY_USER_DISPLAY = "Proxy username";
    public static final String PROXY_PASSWORD = "http.proxy.password";
    public static final String PROXY_PASSWORD_DEFAULT = "";
    public static final String PROXY_PASSWORD_DOC =
            "The password to be used when authenticating with the http proxy.";
    public static final String PROXY_PASSWORD_DISPLAY = "Proxy password";
    public static final String CONNECT_TIMEOUT_MS = "http.connect.timeout.ms";
    public static final int CONNECT_TIMEOUT_MS_DEFAULT =
            Math.toIntExact(TimeUnit.SECONDS.toMillis(30L));
    public static final String CONNECT_TIMEOUT_MS_DOC =
            "Time to wait for a connection to be established.";
    public static final String CONNECT_TIMEOUT_MS_DISPLAY = "HTTP Connect Timeout (ms)";
    public static final String REQUEST_TIMEOUT_MS = "http.request.timeout.ms";
    public static final int REQUEST_TIMEOUT_MS_DEFAULT =
            Math.toIntExact(TimeUnit.SECONDS.toMillis(30L));
    public static final String REQUEST_TIMEOUT_MS_DOC =
            "Time to wait for a request response to arrive.";
    public static final String REQUEST_TIMEOUT_MS_DISPLAY = "HTTP Request Timeout (ms)";
    public static final String AUTH_TYPE = "auth.type";
    private static final String AUTH_TYPE_DEFAULT = AuthType.NONE.toString();
    private static final String AUTH_TYPE_DOC =
            "Authentication type of the endpoint. Valid values  are ``NONE``, ``BASIC``, ``OAUTH2``"
                    + " (Client Credentials grant type only).";
    private static final String AUTH_TYPE_DISPLAY = "Endpoint Authentication type";
    public static final String AUTH_USERNAME = "connection.user";
    private static final String AUTH_USERNAME_DEFAULT = "";
    private static final String AUTH_USERNAME_DOC =
            "The username to be used with an endpoint requiring authentication.";
    private static final String AUTH_USERNAME_DISPLAY = "Auth username";
    public static final String AUTH_PASSWORD = "connection.password";
    private static final String AUTH_PASSWORD_DEFAULT = "";
    private static final String AUTH_PASSWORD_DOC =
            "The password to be used with an endpoint requiring authentication.";
    private static final String AUTH_PASSWORD_DISPLAY = "Auth password";
    public static final String OAUTH_TOKEN_URL = "oauth2.token.url";
    private static final String OAUTH_TOKEN_URL_DEFAULT = "";
    private static final String OAUTH_TOKEN_URL_DOC =
            "The URL to be used for fetching OAuth2 token. Client Credentials is the only supported"
                    + " grant type.";
    private static final String OAUTH_TOKEN_URL_DISPLAY = "OAuth2 token url";
    public static final String OAUTH_CLIENT_ID = "oauth2.client.id";
    private static final String OAUTH_CLIENT_ID_DEFAULT = "";
    private static final String OAUTH_CLIENT_ID_DOC =
            "The client id used when fetching OAuth2 token";
    private static final String OAUTH_CLIENT_ID_DISPLAY = "OAuth2 client id";
    public static final String OAUTH_CLIENT_SCOPE = "oauth2.client.scope";
    private static final String OAUTH_CLIENT_SCOPE_DEFAULT = "any";
    private static final String OAUTH_CLIENT_SCOPE_DOC =
            "The scope used when fetching OAuth2 token";
    private static final String OAUTH_CLIENT_SCOPE_DISPLAY =
            "OAuth2 scope. If empty, this parameter is not set in the authorization request.";
    public static final String OAUTH_CLIENT_SECRET = "oauth2.client.secret";
    private static final String OAUTH_CLIENT_SECRET_DEFAULT = "";
    private static final String OAUTH_CLIENT_SECRET_DOC =
            "The secret used when fetching OAuth2 token";
    private static final String OAUTH_CLIENT_SECRET_DISPLAY = "OAuth2 secret";
    public static final String OAUTH_TOKEN_PROPERTY = "oauth2.token.property";
    public static final String OAUTH_TOKEN_PROPERTY_DEFAULT = "access_token";
    public static final String OAUTH_TOKEN_PROPERTY_DOC =
            "The name of the property containing the OAuth2 token returned by the http proxy."
                    + " Default value is ``access_token``.";
    public static final String OAUTH_TOKEN_PROPERTY_DISPLAY = "OAuth2 token property name";
    public static final String OAUTH_CLIENT_AUTH_MODE = "oauth2.client.auth.mode";
    public static final String OAUTH_CLIENT_AUTH_MODE_DEFAULT = "header";
    public static final String OAUTH_CLIENT_AUTH_MODE_DOC =
            "Specifies how to encode ``client_id`` and ``client_secret`` in the OAuth2"
                    + " authorization request. If set to 'header', the credentials are encoded as an"
                    + " ``'Authorization: Basic <base-64 encoded client_id:client_secret>'`` HTTP"
                    + " header. If set to 'url', then ``client_id`` and ``client_secret`` are sent in"
                    + " body as URL encoded parameters.";
    public static final String OAUTH_CLIENT_AUTH_MODE_DISPLAY = "OAuth2 auth mode mechanism";
    public static final String CLIENT_AUTH_MODE_HEADER = "header";
    public static final String CLIENT_AUTH_MODE_URL = "url";
    public static final String OAUTH_CLIENT_HEADERS = "oauth2.client.headers";
    public static final String OAUTH_CLIENT_HEADERS_DOC =
            "HTTP headers to be included in each request to the OAuth2 client endpoint. Individual"
                    + " headers should be separated by `oauth2.client.header.separator`. Note:"
                    + " 'Content-Type` header if added will be overridden by the connector with value"
                    + " 'application/x-www-form-urlencoded'";
    private static final String OAUTH_CLIENT_HEADERS_DISPLAY = "OAuth2 Client Headers";
    public static final String OAUTH_CLIENT_HEADERS_DEFAULT = "";
    public static final String OAUTH_CLIENT_HEADER_SEPARATOR = "oauth2.client.header.separator";
    private static final String OAUTH_CLIENT_HEADER_SEPARATOR_DOC =
            "Separator character used in `oauth2.client.headers` property.";
    private static final String OAUTH_CLIENT_HEADER_SEPARATOR_DISPLAY = "OAuth2 Header Separator";
    public static final String OAUTH_CLIENT_HEADER_SEPARATOR_DEFAULT = "|";
    public static final String OAUTH_SHOULD_ADD_JWT = "oauth2.jwt.enabled";
    private static final String OAUTH_SHOULD_ADD_JWT_DOC =
            "Whether to generate and add jwt token to request. If selected, jwt token will be added"
                    + " as jwt_token request param";
    private static final String OAUTH_SHOULD_ADD_JWT_DISPLAY = "Should add jwt token";
    private static final String OAUTH_SHOULD_ADD_JWT_DEFAULT = "false";
    public static final String OAUTH_JWT_KEYSTORE_PATH = "oauth2.jwt.keystore.path";
    private static final String OAUTH_JWT_KEYSTORE_PATH_DOC =
            "Path to keystore containing key to use to generate JWT.";
    private static final String OAUTH_JWT_KEYSTORE_PATH_DISPLAY = "JWT Keystore path";
    private static final String OAUTH_JWT_KEYSTORE_PATH_DEFAULT = "";
    public static final String OAUTH_JWT_KEYSTORE_PASSWORD = "oauth2.jwt.keystore.password";
    private static final String OAUTH_JWT_KEYSTORE_PASSWORD_DOC =
            "Password to access JWT keystore.";
    private static final String OAUTH_JWT_KEYSTORE_PASSWORD_DISPLAY = "JWT Keystore password";
    private static final String OAUTH_JWT_KEYSTORE_PASSWORD_DEFAULT = "";
    public static final String OAUTH_JWT_KEYSTORE_TYPE = "oauth2.jwt.keystore.type";
    private static final String OAUTH_JWT_KEYSTORE_TYPE_DOC = "JWT Keystore type";
    private static final String OAUTH_JWT_KEYSTORE_TYPE_DISPLAY = "JWT Keystore type";
    private static final String OAUTH_JWT_KEYSTORE_PKCS12_TYPE = "PKCS12";
    private static final String OAUTH_JWT_KEYSTORE_JKS_TYPE = "JKS";
    private static final String OAUTH_JWT_KEYSTORE_TYPE_DEFAULT = "JKS";
    public static final String OAUTH_JWT_CLAIMSET = "oauth2.jwt.claimset";
    private static final String OAUTH_JWT_CLAIMSET_DOC = "JSON containing JWT claims";
    private static final String OAUTH_JWT_CLAIMSET_DISPLAY = "JWT JSON claims";
    private static final String OAUTH_JWT_CLAIMSET_DEFAULT = "";
    public static final String OAUTH_JWT_SIGNATURE_ALGORITHM = "oauth2.jwt.signature.algorithm";
    private static final String OAUTH_JWT_SIGNATURE_ALGORITHM_DOC =
            "Algorithm to use for signing claims";
    private static final String OAUTH_JWT_SIGNATURE_ALGORITHM_DISPLAY = "JWT signature algorithm";
    private static final String OAUTH_JWT_SIGNATURE_ALGORITHM_DEFAULT = "rs256";
    public static final String REPORT_ERRORS_AS_PROPERTY = "report.errors.as";
    public static final String REPORT_ERRORS_AS_DEFAULT =
            ReportErrorAs.ERROR_STRING.name().toLowerCase();
    public static final String REPORT_ERRORS_AS_DOC =
            "Dictates the content of records produced to the error topic. If set to"
                    + " ``error_string``, the value would be a human readable string describing the"
                    + " failure. The value will include some or all of the following information if"
                    + " available: http response code, reason phrase, submitted payload, url, response"
                    + " content, exception and error message.\n"
                    + "If set to http_response, the value would be the plain response content for the"
                    + " request which failed to write the record. \n"
                    + "In both modes, any information about the failure will also be included in the"
                    + " error records headers. \n";
    public static final String REPORT_ERRORS_AS_DISPLAY = "Report errors as";
    public static final String DISALLOW_LOCAL_IPS = "connection.disallow.local.ips";
    private static final String DISALLOW_LOCAL_IPS_DOC =
            "Disallow local IP addresses after DNS resolution.";
    public static final boolean DISALLOW_LOCAL_IPS_DEFAULT = false;
    public static final String DISALLOW_PRIVATE_IPS = "connection.disallow.private.ips";
    private static final String DISALLOW_PRIVATE_IPS_DOC =
            "Disallow private IP addresses after DNS resolution.";
    public static final boolean DISALLOW_PRIVATE_IPS_DEFAULT = false;
    public static final String DISALLOW_CLASS_E_IPS = "connection.disallow.class.e.ips";
    private static final String DISALLOW_CLASS_E_IPS_DOC =
            "Disallow Class E IP addresses after DNS resolution.";
    public static final boolean DISALLOW_CLASS_E_IPS_DEFAULT = false;
    public static final String DISALLOW_CIDR_RANGES = "connection.disallow.cidr.ranges";
    private static final String DISALLOW_CIDR_RANGES_DOC =
            "Disallow IP addresses from the configured CIDR ranges after DNS resolution.";
    private static final String DISALLOW_CIDR_RANGES_DEFAULT = "";
    public static final String ALLOW_CIDR_RANGES = "connection.allow.cidr.ranges";
    private static final String ALLOW_CIDR_RANGES_DOC =
            "Allow IP addresses from the configured CIDR ranges after DNS resolution.";
    private static final String ALLOW_CIDR_RANGES_DEFAULT = "";
    public static final String CSFLE_ENABLED = "csfle.enabled";
    private static final String CSFLE_ENABLED_DEFAULT = "false";
    private static final String CSFLE_ENABLED_DOCS = "Whether csfle is enabled";
    public static final String SEND_DELETE_IN_ORDER = "deletes.send.in.order";
    private static final String SEND_DELETE_IN_ORDER_DOC =
            "Flag denoting whether delete request for tombstone should be sent in order. By"
                    + " default, the delete request will be sent immediately on encountering a"
                    + " tombstone record while other non-tombstone records gets batched and will be"
                    + " sent only when batch is full. To override the default behavior and to send"
                    + " tombstone record in order before processing next set of records, this property"
                    + " needs to set to true. Setting this to true will ensure all records that all"
                    + " tombstone/non-tombstone records are sent in order. ";
    private static final String SEND_DELETE_IN_ORDER_DEFAULT = "false";
    public static final String CONNECTION_SSL_CONFIG_PREFIX = "https.";
    private static final String CONNECTION_GROUP = "Connection";
    private static final String RETRIES_GROUP = "Retries";
    private static final String REGEX_GROUP = "Regex";
    private static final String BATCHING_GROUP = "Batching";
    private static final String SSL_GROUP = "Security";
    private static final String AUTH_GROUP = "Authorization";
    private static final String ON_FAILURE_GROUP = "On Failure";
    private static final ConfigDef.Range NON_NEGATIVE_INT_VALIDATOR =
            ConfigDef.Range.atLeast((Number) 1);
    private final ReporterConfig reporterConfig;
    private final JsonFormatterConfig jsonFormatterConfig;
    private static final Validators.ComposeableValidator PATTERN_SUBSTITUTION_VALIDATOR =
            Validators.first()
                    .transform(
                            "Substituting templates tokens in URL",
                            (key, value) -> {
                                if (value instanceof String) {
                                    value =
                                            TemplateUrlUtils.replaceAllTemplateTokensInUrl(
                                                    (String) value);
                                }
                                return value;
                            })
                    .then(
                            (ConfigDef.Validator)
                                    Validators.validUri((String[]) new String[]{"http", "https"}));
    private static final Predicate<Object> IS_OAUTH_JWT_ENABLED =
            v -> "true".equals(String.valueOf(v));

    public String getHttpApiUrl() {
        return this.httpApiUrl;
    }

    public RequestMethod getRequestMethod() {
        return this.requestMethod;
    }

    public BehaviorOnNullValues getBehaviorOnNullValues() {
        return this.behaviorOnNullValues;
    }

    public int getMaxRetries() {
        return this.maxRetries;
    }

    public BehaviorOnError behaviorOnError() {
        return this.behaviorOnError;
    }

    public int getRetryBackoffMs() {
        return this.retryBackoffMs;
    }

    public int getConnectTimeoutMs() {
        return this.connectTimeoutMs;
    }

    public int getRequestTimeoutMs() {
        return this.requestTimeoutMs;
    }

    public String getHeaders() {
        return this.headers;
    }

    public String getHeaderSeparator() {
        return this.headerSeparator;
    }

    public Map<Pattern, String> getRegexReplacements() {
        return this.regexReplacements;
    }

    public RecordFormat getRequestBodyFormat() {
        return this.requestBodyFormat;
    }

    public boolean isBatchJsonAsArray() {
        return this.batchJsonAsArray;
    }

    public String getBatchKeyPattern() {
        return this.batchKeyPattern;
    }

    public String getBatchPrefix() {
        return this.batchPrefix;
    }

    public String getBatchSuffix() {
        return this.batchSuffix;
    }

    public String getBatchSeparator() {
        if (!this.batchSeparator.equals(BATCH_SEPARATOR_DEFAULT)) {
            return this.batchSeparator;
        }
        return this.batchSeparatorWithTypo;
    }

    public int getBatchMaxSize() {
        return this.batchMaxSize;
    }

    public String getProxyHost() {
        return this.proxyHost;
    }

    public int getProxyPort() {
        return this.proxyPort;
    }

    public String getProxyUser() {
        return this.proxyUser;
    }

    public Password getProxyPassword() {
        return this.proxyPassword;
    }

    public AuthType getAuthType() {
        return this.authType;
    }

    public String getAuthUsername() {
        return this.authUsername;
    }

    public Password getAuthPassword() {
        return this.authPassword;
    }

    public String getOauthTokenUrl() {
        return this.oauthTokenUrl;
    }

    public String getOauthClientId() {
        return this.oauthClientId;
    }

    public String getOauthClientScope() {
        return this.oauthClientScope;
    }

    public String getOauthSecretsEncoding() {
        return this.oauthSecretsEncoding.toLowerCase();
    }

    public Password getOauthClientSecret() {
        return this.oauthClientSecret;
    }

    public String getOauthTokenProperty() {
        return this.oauthTokenProperty;
    }

    public String getOauthClientHeaders() {
        return this.oauthClientHeaders;
    }

    public String getOauthClientHeaderSeparator() {
        return this.oauthClientHeaderSeparator;
    }

    public String getOauthJwtKeystorePath() {
        return this.oauthJwtKeystorePath;
    }

    public String getOauthJwtKeystorePassword() {
        return this.oauthJwtKeystorePassword;
    }

    public String getOauthJwtKeystoreType() {
        return this.oauthJwtKeyStoreType;
    }

    public String getOauthJwtClaimset() {
        return this.oauthJwtClaimset;
    }

    public String getOauthJwtSignatureAlgorithm() {
        return this.oauthJwtSignatureAlgorithm;
    }

    public RetriableHttpStatusCodes getRetriableStatusCodes() {
        return this.retriableHttpStatusCodes;
    }

    public ReportErrorAs reportErrorAs() {
        return this.reportErrorAs;
    }

    public boolean disallowLocalIps() {
        return this.disallowLocalIps;
    }

    public boolean disallowPrivateIps() {
        return this.disallowPrivateIps;
    }

    public boolean disallowClassEIps() {
        return this.disallowClassEIps;
    }

    public List<String> disallowCidrRanges() {
        return this.disallowCidrRanges;
    }

    public List<String> allowCidrRanges() {
        return this.allowCidrRanges;
    }

    public boolean sendDeleteInOrder() {
        return this.sendDeleteInOrder;
    }

    public boolean shouldAddJwtToken() {
        return this.shouldAddOauth2Jwt;
    }

    public HttpSinkConfig(Map<?, ?> originals) {
        super(HttpSinkConfig.config(), originals);
        this.requestMethod = RequestMethod.valueOf(this.getString(REQUEST_METHOD).toUpperCase());
        this.behaviorOnNullValues =
                BehaviorOnNullValues.valueOf(this.getString(BEHAVIOR_ON_NULL_VALUES).toUpperCase());
        this.behaviorOnError =
                BehaviorOnError.valueOf(this.getString(BEHAVIOR_ON_ERROR).toUpperCase());
        this.headers = this.getString("headers");
        this.headerSeparator = this.getString(HEADER_SEPARATOR);
        this.regexReplacements = this.computeRegexReplacements();
        this.requestBodyFormat =
                RecordFormat.valueOfIgnoreCase(this.getString(REQUEST_BODY_FORMAT));
        this.batchJsonAsArray = this.getBoolean(BATCH_JSON_AS_ARRAY);
        this.batchKeyPattern = this.getString(BATCH_KEY_PATTERN);
        this.batchMaxSize = this.getInt(BATCH_MAX_SIZE);
        this.batchPrefix = this.getString(BATCH_PREFIX);
        this.batchSuffix = this.getString(BATCH_SUFFIX);
        this.batchSeparator = this.getString(BATCH_SEPARATOR);
        this.batchSeparatorWithTypo = this.getString(BATCH_SEPARATOR_WITH_TYPO);
        this.proxyHost = this.getString(PROXY_HOST);
        this.proxyPort = this.getInt(PROXY_PORT);
        this.proxyUser = this.getString(PROXY_USER);
        this.proxyPassword = this.getPassword(PROXY_PASSWORD);
        this.authType = AuthType.valueOf(this.getString(AUTH_TYPE).toUpperCase());
        this.authUsername = this.getString(AUTH_USERNAME);
        this.authPassword = this.getPassword(AUTH_PASSWORD);
        this.oauthTokenUrl = this.getString(OAUTH_TOKEN_URL);
        this.oauthClientId = this.getString(OAUTH_CLIENT_ID);
        this.oauthClientSecret = this.getPassword(OAUTH_CLIENT_SECRET);
        this.oauthTokenProperty = this.getString(OAUTH_TOKEN_PROPERTY);
        this.oauthClientScope = this.getString(OAUTH_CLIENT_SCOPE);
        this.oauthSecretsEncoding = this.getString(OAUTH_CLIENT_AUTH_MODE);
        this.oauthClientHeaders = this.getString(OAUTH_CLIENT_HEADERS);
        this.oauthClientHeaderSeparator = this.getString(OAUTH_CLIENT_HEADER_SEPARATOR);
        this.shouldAddOauth2Jwt = this.getBoolean(OAUTH_SHOULD_ADD_JWT);
        this.oauthJwtKeystorePath = this.getString(OAUTH_JWT_KEYSTORE_PATH);
        this.oauthJwtKeystorePassword =
                this.getPassword(OAUTH_JWT_KEYSTORE_PASSWORD) != null
                        ? this.getPassword(OAUTH_JWT_KEYSTORE_PASSWORD).value()
                        : "";
        this.oauthJwtKeyStoreType = this.getString(OAUTH_JWT_KEYSTORE_TYPE).toUpperCase();
        this.oauthJwtClaimset = this.getString(OAUTH_JWT_CLAIMSET);
        this.oauthJwtSignatureAlgorithm =
                this.getString(OAUTH_JWT_SIGNATURE_ALGORITHM).toUpperCase();
        this.retriableHttpStatusCodes =
                RetriableHttpStatusCodes.fromString((String) this.getString(RETRY_ON_CODES));
        this.reportErrorAs =
                ReportErrorAs.valueOf(this.getString(REPORT_ERRORS_AS_PROPERTY).toUpperCase());
        this.disallowLocalIps = this.getBoolean(DISALLOW_LOCAL_IPS);
        this.disallowPrivateIps = this.getBoolean(DISALLOW_PRIVATE_IPS);
        this.disallowClassEIps = this.getBoolean(DISALLOW_CLASS_E_IPS);
        this.disallowCidrRanges = this.getList(DISALLOW_CIDR_RANGES);
        this.allowCidrRanges = this.getList(ALLOW_CIDR_RANGES);
        this.sendDeleteInOrder = this.getBoolean(SEND_DELETE_IN_ORDER);
        this.reporterConfig =
                new ReporterConfig(
                        (String) originals.get("name"),
                        null,
                        null,
                        this.originalsWithPrefix("reporter."));
        this.jsonFormatterConfig =
                new JsonFormatterConfig(
                        this.originalsWithPrefix((Object) ((Object) RecordFormat.JSON) + "."));
    }

    private Map<Pattern, String> computeRegexReplacements() {
        if (this.getString(REGEX_PATTERNS).isEmpty()
                && this.getString(REGEX_REPLACEMENTS).isEmpty()) {
            return Collections.emptyMap();
        }
        String separator = this.getString(REGEX_SEPARATOR);
        String[] patterns = this.getString(REGEX_PATTERNS).split(separator);
        String[] replacements = this.getString(REGEX_REPLACEMENTS).split(separator);
        try {
            if (replacements.length > patterns.length) {
                throw new ConfigException(
                        REGEX_REPLACEMENTS,
                        (Object) this.getString(REGEX_REPLACEMENTS),
                        "List has "
                                + (replacements.length - patterns.length)
                                + " more elements than "
                                + REGEX_PATTERNS);
            }
            if (patterns.length > replacements.length) {
                throw new ConfigException(
                        REGEX_PATTERNS,
                        (Object) this.getString(REGEX_PATTERNS),
                        "List has "
                                + (patterns.length - replacements.length)
                                + " more elements than "
                                + REGEX_REPLACEMENTS);
            }
        } catch (ConfigException e) {
            log.warn("Silently ignoring", (Throwable) e);
        }
        HashMap<Pattern, String> map = new HashMap<Pattern, String>();
        for (int i = 0; i < Math.min(patterns.length, replacements.length); ++i) {
            try {
                map.put(Pattern.compile(patterns[i]), replacements[i]);
                continue;
            } catch (PatternSyntaxException e) {
                throw new ConfigException(
                        REGEX_PATTERNS,
                        (Object) this.getString(REGEX_PATTERNS),
                        "Failed to compile pattern at index " + i + ": " + e.getMessage());
            }
        }
        return Collections.unmodifiableMap(map);
    }

    private static void addConnectionGroup(ConfigDef configDef) {
        int order = 0;
        configDef
                .define(
                        HTTP_API_URL,
                        ConfigDef.Type.STRING,
                        ConfigDef.NO_DEFAULT_VALUE,
                        (ConfigDef.Validator) PATTERN_SUBSTITUTION_VALIDATOR,
                        ConfigDef.Importance.HIGH,
                        HTTP_API_URL_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.LONG,
                        HTTP_API_URL_DISPLAY)
                .define(
                        REQUEST_METHOD,
                        ConfigDef.Type.STRING,
                        (Object) REQUEST_METHOD_DEFAULT,
                        (ConfigDef.Validator)
                                Validators.oneStringOf(
                                        RequestMethod.getValidMethods(), (boolean) false),
                        ConfigDef.Importance.HIGH,
                        REQUEST_METHOD_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        REQUEST_METHOD_DISPLAY,
                        Recommenders.enumValues(RequestMethod.class, (Enum[]) new RequestMethod[0]))
                .define(
                        BEHAVIOR_ON_NULL_VALUES,
                        ConfigDef.Type.STRING,
                        (Object) BEHAVIOR_ON_NULL_VALUES_DEFAULT,
                        (ConfigDef.Validator) Validators.oneOf(BehaviorOnNullValues.class),
                        ConfigDef.Importance.LOW,
                        BEHAVIOR_ON_NULL_VALUES_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        BEHAVIOR_ON_NULL_VALUES_DISPLAY,
                        Recommenders.enumValues(
                                BehaviorOnNullValues.class, (Enum[]) new BehaviorOnNullValues[0]))
                .define(
                        BEHAVIOR_ON_ERROR,
                        ConfigDef.Type.STRING,
                        (Object) BEHAVIOR_ON_ERROR_DEFAULT,
                        (ConfigDef.Validator) Validators.oneOf(BehaviorOnError.class),
                        ConfigDef.Importance.LOW,
                        BEHAVIOR_ON_ERROR_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        BEHAVIOR_ON_ERRORS_DISPLAY,
                        Recommenders.enumValues(
                                BehaviorOnError.class, (Enum[]) new BehaviorOnError[0]))
                .define(
                        "headers",
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        HEADERS_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        "headers")
                .define(
                        HEADER_SEPARATOR,
                        ConfigDef.Type.STRING,
                        (Object) "|",
                        ConfigDef.Importance.HIGH,
                        HEADER_SEPARATOR_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        HEADER_SEPARATOR_DISPLAY)
                .define(
                        PROXY_HOST,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        PROXY_HOST_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        PROXY_HOST_DISPLAY)
                .define(
                        PROXY_PORT,
                        ConfigDef.Type.INT,
                        (Object) 0,
                        (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 0),
                        ConfigDef.Importance.HIGH,
                        PROXY_PORT_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        PROXY_PORT_DISPLAY)
                .define(
                        PROXY_USER,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        PROXY_USER_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        PROXY_USER_DISPLAY)
                .define(
                        PROXY_PASSWORD,
                        ConfigDef.Type.PASSWORD,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        PROXY_PASSWORD_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        PROXY_PASSWORD_DISPLAY)
                .define(
                        CONNECT_TIMEOUT_MS,
                        ConfigDef.Type.INT,
                        (Object) CONNECT_TIMEOUT_MS_DEFAULT,
                        (ConfigDef.Validator) NON_NEGATIVE_INT_VALIDATOR,
                        ConfigDef.Importance.MEDIUM,
                        CONNECT_TIMEOUT_MS_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        CONNECT_TIMEOUT_MS_DISPLAY)
                .define(
                        REQUEST_TIMEOUT_MS,
                        ConfigDef.Type.INT,
                        (Object) REQUEST_TIMEOUT_MS_DEFAULT,
                        (ConfigDef.Validator) NON_NEGATIVE_INT_VALIDATOR,
                        ConfigDef.Importance.MEDIUM,
                        REQUEST_TIMEOUT_MS_DOC,
                        CONNECTION_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        REQUEST_TIMEOUT_MS_DISPLAY)
                .defineInternal(
                        DISALLOW_LOCAL_IPS,
                        ConfigDef.Type.BOOLEAN,
                        (Object) false,
                        null,
                        ConfigDef.Importance.LOW,
                        DISALLOW_LOCAL_IPS_DOC)
                .defineInternal(
                        DISALLOW_PRIVATE_IPS,
                        ConfigDef.Type.BOOLEAN,
                        (Object) false,
                        null,
                        ConfigDef.Importance.LOW,
                        DISALLOW_PRIVATE_IPS_DOC)
                .defineInternal(
                        DISALLOW_CLASS_E_IPS,
                        ConfigDef.Type.BOOLEAN,
                        (Object) false,
                        null,
                        ConfigDef.Importance.LOW,
                        DISALLOW_CLASS_E_IPS_DOC)
                .defineInternal(
                        DISALLOW_CIDR_RANGES,
                        ConfigDef.Type.LIST,
                        (Object) "",
                        null,
                        ConfigDef.Importance.LOW,
                        DISALLOW_CIDR_RANGES_DOC)
                .defineInternal(
                        ALLOW_CIDR_RANGES,
                        ConfigDef.Type.LIST,
                        (Object) "",
                        null,
                        ConfigDef.Importance.LOW,
                        ALLOW_CIDR_RANGES_DOC)
                .defineInternal(
                        SEND_DELETE_IN_ORDER,
                        ConfigDef.Type.BOOLEAN,
                        (Object) "false",
                        null,
                        ConfigDef.Importance.LOW,
                        SEND_DELETE_IN_ORDER_DOC);
    }

    private static void addAuthGroup(ConfigDef configDef) {
        int order = 0;
        configDef
                .define(
                        AUTH_TYPE,
                        ConfigDef.Type.STRING,
                        (Object) AUTH_TYPE_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        AUTH_TYPE_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        AUTH_TYPE_DISPLAY,
                        Recommenders.enumValues(AuthType.class, (Enum[]) new AuthType[0]))
                .define(
                        AUTH_USERNAME,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        AUTH_USERNAME_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        AUTH_USERNAME_DISPLAY)
                .define(
                        AUTH_PASSWORD,
                        ConfigDef.Type.PASSWORD,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        AUTH_PASSWORD_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        AUTH_PASSWORD_DISPLAY)
                .define(
                        OAUTH_TOKEN_URL,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        OAUTH_TOKEN_URL_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        OAUTH_TOKEN_URL_DISPLAY)
                .define(
                        OAUTH_CLIENT_ID,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        OAUTH_CLIENT_ID_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        OAUTH_CLIENT_ID_DISPLAY)
                .define(
                        OAUTH_CLIENT_SECRET,
                        ConfigDef.Type.PASSWORD,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        OAUTH_CLIENT_SECRET_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        OAUTH_CLIENT_SECRET_DISPLAY)
                .define(
                        OAUTH_TOKEN_PROPERTY,
                        ConfigDef.Type.STRING,
                        (Object) OAUTH_TOKEN_PROPERTY_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        OAUTH_TOKEN_PROPERTY_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        OAUTH_TOKEN_PROPERTY_DISPLAY)
                .define(
                        OAUTH_CLIENT_AUTH_MODE,
                        ConfigDef.Type.STRING,
                        (Object) "header",
                        (ConfigDef.Validator)
                                Validators.oneOf(
                                        (String[]) new String[]{"header", CLIENT_AUTH_MODE_URL}),
                        ConfigDef.Importance.LOW,
                        OAUTH_CLIENT_AUTH_MODE_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        OAUTH_CLIENT_AUTH_MODE_DISPLAY)
                .define(
                        OAUTH_CLIENT_SCOPE,
                        ConfigDef.Type.STRING,
                        (Object) OAUTH_CLIENT_SCOPE_DEFAULT,
                        ConfigDef.Importance.LOW,
                        OAUTH_CLIENT_SCOPE_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        OAUTH_CLIENT_SCOPE_DISPLAY)
                .define(
                        OAUTH_CLIENT_HEADERS,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.LOW,
                        OAUTH_CLIENT_HEADERS_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        OAUTH_CLIENT_HEADERS_DISPLAY)
                .define(
                        OAUTH_CLIENT_HEADER_SEPARATOR,
                        ConfigDef.Type.STRING,
                        (Object) "|",
                        ConfigDef.Importance.LOW,
                        OAUTH_CLIENT_HEADER_SEPARATOR_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        OAUTH_CLIENT_HEADER_SEPARATOR_DISPLAY);
        HttpSinkConfig.addJwtConfigs(configDef, order);
    }

    private static void addJwtConfigs(ConfigDef configDef, int order) {
        configDef
                .define(
                        OAUTH_SHOULD_ADD_JWT,
                        ConfigDef.Type.BOOLEAN,
                        (Object) "false",
                        ConfigDef.Importance.MEDIUM,
                        OAUTH_SHOULD_ADD_JWT_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        OAUTH_SHOULD_ADD_JWT_DISPLAY)
                .define(
                        OAUTH_JWT_KEYSTORE_PATH,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.MEDIUM,
                        OAUTH_JWT_KEYSTORE_PATH_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        OAUTH_JWT_KEYSTORE_PATH_DISPLAY,
                        Recommenders.visibleIf((String) OAUTH_SHOULD_ADD_JWT, IS_OAUTH_JWT_ENABLED))
                .define(
                        OAUTH_JWT_KEYSTORE_PASSWORD,
                        ConfigDef.Type.PASSWORD,
                        (Object) "",
                        ConfigDef.Importance.MEDIUM,
                        OAUTH_JWT_KEYSTORE_PASSWORD_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        OAUTH_JWT_KEYSTORE_PASSWORD_DISPLAY,
                        Recommenders.visibleIf((String) OAUTH_SHOULD_ADD_JWT, IS_OAUTH_JWT_ENABLED))
                .define(
                        OAUTH_JWT_KEYSTORE_TYPE,
                        ConfigDef.Type.STRING,
                        (Object) "JKS",
                        (ConfigDef.Validator)
                                Validators.oneOfAnyCase(
                                        (String[])
                                                new String[]{
                                                        "JKS", OAUTH_JWT_KEYSTORE_PKCS12_TYPE
                                                }),
                        ConfigDef.Importance.MEDIUM,
                        "JWT Keystore type",
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        "JWT Keystore type",
                        Recommenders.visibleIf(
                                (String) OAUTH_SHOULD_ADD_JWT,
                                IS_OAUTH_JWT_ENABLED,
                                (ConfigDef.Recommender)
                                        Recommenders.anyOf(
                                                (Object[])
                                                        new Object[]{
                                                                "JKS", OAUTH_JWT_KEYSTORE_PKCS12_TYPE
                                                        })))
                .define(
                        OAUTH_JWT_CLAIMSET,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.MEDIUM,
                        OAUTH_JWT_CLAIMSET_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        OAUTH_JWT_CLAIMSET_DISPLAY,
                        Recommenders.visibleIf((String) OAUTH_SHOULD_ADD_JWT, IS_OAUTH_JWT_ENABLED))
                .define(
                        OAUTH_JWT_SIGNATURE_ALGORITHM,
                        ConfigDef.Type.STRING,
                        (Object) OAUTH_JWT_SIGNATURE_ALGORITHM_DEFAULT,
                        (ConfigDef.Validator)
                                Validators.oneStringOf(
                                        SignatureAlgorithm.getValidValues(), (boolean) false),
                        ConfigDef.Importance.LOW,
                        OAUTH_JWT_SIGNATURE_ALGORITHM_DOC,
                        AUTH_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        OAUTH_JWT_SIGNATURE_ALGORITHM_DISPLAY,
                        Recommenders.visibleIf(
                                (String) OAUTH_SHOULD_ADD_JWT,
                                IS_OAUTH_JWT_ENABLED,
                                (ConfigDef.Recommender)
                                        Recommenders.enumValues(
                                                SignatureAlgorithm.class,
                                                (Enum[]) new SignatureAlgorithm[0])));
    }

    private static void addRetriesGroup(ConfigDef configDef) {
        int order = 0;
        configDef
                .define(
                        MAX_RETRIES,
                        ConfigDef.Type.INT,
                        (Object) 5,
                        (ConfigDef.Validator) NON_NEGATIVE_INT_VALIDATOR,
                        ConfigDef.Importance.MEDIUM,
                        MAX_RETRIES_DOC,
                        RETRIES_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        MAX_RETRIES_DISPLAY)
                .define(
                        RETRY_BACKOFF_MS,
                        ConfigDef.Type.INT,
                        (Object) RETRY_BACKOFF_MS_DEFAULT,
                        (ConfigDef.Validator) NON_NEGATIVE_INT_VALIDATOR,
                        ConfigDef.Importance.MEDIUM,
                        RETRY_BACKOFF_MS_DOC,
                        RETRIES_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        RETRY_BACKOFF_MS_DISPLAY)
                .define(
                        RETRY_ON_CODES,
                        ConfigDef.Type.STRING,
                        (Object) RETRY_ON_CODES_DEFAULT,
                        (ConfigDef.Validator) new RetryOnCodesValidator(),
                        ConfigDef.Importance.MEDIUM,
                        RETRY_ON_CODES_DOC,
                        RETRIES_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        RETRY_ON_CODES_DISPLAY);
    }

    private static void addOnFailureGroup(ConfigDef configDef) {
        int order = 0;
        configDef.define(
                REPORT_ERRORS_AS_PROPERTY,
                ConfigDef.Type.STRING,
                (Object) REPORT_ERRORS_AS_DEFAULT,
                (ConfigDef.Validator) Validators.oneOf(ReportErrorAs.class),
                ConfigDef.Importance.MEDIUM,
                REPORT_ERRORS_AS_DOC,
                ON_FAILURE_GROUP,
                ++order,
                ConfigDef.Width.SHORT,
                REPORT_ERRORS_AS_DISPLAY,
                Recommenders.visibleIf(
                        (String) "reporter.error.topic.name",
                        (Object)
                                Validators.anyOf(
                                        (ConfigDef.Validator[])
                                                new ConfigDef.Validator[]{
                                                        Validators.nonEmptyString(),
                                                        Validators.notNull()
                                                }),
                        (ConfigDef.Recommender)
                                Recommenders.enumValues(
                                        ReportErrorAs.class, (Enum[]) new ReportErrorAs[0])));
    }

    private static void addRegexGroup(ConfigDef configDef) {
        int order = 0;
        configDef
                .define(
                        REGEX_PATTERNS,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.LOW,
                        REGEX_PATTERNS_DOC,
                        REGEX_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        REGEX_PATTERNS_DISPLAY)
                .define(
                        REGEX_REPLACEMENTS,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.LOW,
                        REGEX_REPLACEMENTS_DOC,
                        REGEX_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        REGEX_REPLACEMENTS_DISPLAY)
                .define(
                        REGEX_SEPARATOR,
                        ConfigDef.Type.STRING,
                        (Object) REGEX_SEPARATOR_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        REGEX_SEPARATOR_DOC,
                        REGEX_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        REGEX_SEPARATOR_DISPLAY);
    }

    protected static void addCsfleConfigs(ConfigDef configDef) {
        configDef.defineInternal(
                CSFLE_ENABLED,
                ConfigDef.Type.BOOLEAN,
                (Object) "false",
                null,
                ConfigDef.Importance.LOW,
                CSFLE_ENABLED_DOCS);
    }

    private static void addBatchingGroup(ConfigDef configDef) {
        int order = 0;
        configDef
                .define(
                        REQUEST_BODY_FORMAT,
                        ConfigDef.Type.STRING,
                        (Object) REQUEST_BODY_FORMAT_DEFAULT,
                        (ConfigDef.Validator) Validators.oneOf(RecordFormat.asStringList()),
                        ConfigDef.Importance.MEDIUM,
                        REQUEST_BODY_FORMAT_DOC,
                        BATCHING_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        REQUEST_BODY_FORMAT_DISPLAY)
                .define(
                        BATCH_JSON_AS_ARRAY,
                        ConfigDef.Type.BOOLEAN,
                        (Object) true,
                        ConfigDef.Importance.HIGH,
                        BATCH_JSON_AS_ARRAY_DOC,
                        BATCHING_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        BATCH_JSON_AS_ARRAY_DISPLAY)
                .define(
                        BATCH_KEY_PATTERN,
                        ConfigDef.Type.STRING,
                        (Object) BATCH_KEY_PATTERN_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        BATCH_KEY_PATTERN_DOC,
                        BATCHING_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        BATCH_KEY_PATTERN_DISPLAY)
                .define(
                        BATCH_MAX_SIZE,
                        ConfigDef.Type.INT,
                        (Object) 1,
                        (ConfigDef.Validator) NON_NEGATIVE_INT_VALIDATOR,
                        ConfigDef.Importance.HIGH,
                        BATCH_MAX_SIZE_DOC,
                        BATCHING_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        BATCH_MAX_SIZE_DISPLAY)
                .define(
                        BATCH_PREFIX,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        BATCH_PREFIX_DOC,
                        BATCHING_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        BATCH_PREFIX_DISPLAY)
                .define(
                        BATCH_SUFFIX,
                        ConfigDef.Type.STRING,
                        (Object) "",
                        ConfigDef.Importance.HIGH,
                        BATCH_SUFFIX_DOC,
                        BATCHING_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        BATCH_SUFFIX_DISPLAY)
                .define(
                        BATCH_SEPARATOR,
                        ConfigDef.Type.STRING,
                        (Object) BATCH_SEPARATOR_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        BATCH_SEPARATOR_DOC,
                        BATCHING_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        BATCH_SEPARATOR_DISPLAY)
                .define(
                        BATCH_SEPARATOR_WITH_TYPO,
                        ConfigDef.Type.STRING,
                        (Object) BATCH_SEPARATOR_DEFAULT,
                        ConfigDef.Importance.HIGH,
                        BATCH_SEPARATOR_DOC,
                        BATCHING_GROUP,
                        ++order,
                        ConfigDef.Width.SHORT,
                        BATCH_SEPARATOR_DISPLAY)
                .define(
                        JSON_DECIMAL_FORMAT,
                        ConfigDef.Type.STRING,
                        (Object) JSON_DECIMAL_FORMAT_DEFAULT,
                        (ConfigDef.Validator) Validators.oneOfUppercase(DecimalFormat.class),
                        ConfigDef.Importance.LOW,
                        JSON_DECIMAL_FORMAT_DOC,
                        BATCHING_GROUP,
                        ++order,
                        ConfigDef.Width.MEDIUM,
                        JSON_DECIMAL_FORMAT_DISPLAY);
    }

    public static ConfigDef config() {
        ConfigDef configDef = new ConfigDef();
        HttpSinkConfig.addConnectionGroup(configDef);
        HttpSinkConfig.addAuthGroup(configDef);
        HttpSinkConfig.addRetriesGroup(configDef);
        HttpSinkConfig.addRegexGroup(configDef);
        HttpSinkConfig.addBatchingGroup(configDef);
        HttpSinkConfig.addCsfleConfigs(configDef);
        HttpSinkConfig.addOnFailureGroup(configDef);
        ConfigDef sslConfigDef = new ConfigDef();
        SslConfigs.addClientSslSupport((ConfigDef) sslConfigDef);
        configDef.embed(
                CONNECTION_SSL_CONFIG_PREFIX,
                SSL_GROUP,
                configDef.configKeys().size() + 1,
                sslConfigDef);
        ReporterConfig.config().prefixKeyNames("reporter.").addKeysTo(configDef, null);
        return configDef;
    }

    public ReporterConfig reporterConfig() {
        return this.reporterConfig;
    }

    public JsonFormatterConfig jsonFormatterConfig() {
        return this.jsonFormatterConfig;
    }

    public Map<String, Object> sslConfigs() {
        ConfigDef sslConfigDef = new ConfigDef();
        SslConfigs.addClientSslSupport((ConfigDef) sslConfigDef);
        return sslConfigDef.parse(this.originalsWithPrefix(CONNECTION_SSL_CONFIG_PREFIX));
    }

    public boolean isProxyEnabled() {
        return !StringUtils.isBlank((String) this.getProxyHost()) && this.getProxyPort() > 0;
    }

    public static void main(String[] args) {
        System.out.println(HttpSinkConfig.config().toEnrichedRst());
    }

    private static String getProtocol(String url) throws MalformedURLException {
        return new URL(url).getProtocol();
    }

    public boolean csfleEnabled() {
        return this.getBoolean(CSFLE_ENABLED);
    }

    public boolean sslEnabled() {
        return this.hasSslProtocol(this.httpApiUrl)
                || this.getAuthType() == AuthType.OAUTH2
                && this.hasSslProtocol(this.getOauthTokenUrl());
    }

    private boolean hasSslProtocol(String url) {
        try {
            return "https".equalsIgnoreCase(HttpSinkConfig.getProtocol(url));
        } catch (MalformedURLException e) {
            return false;
        }
    }

    private static final class RetryOnCodesValidator implements ConfigDef.Validator {
        private RetryOnCodesValidator() {
        }

        public void ensureValid(String name, Object value) {
            try {
                RetriableHttpStatusCodes.fromString((String) ((String) value));
            } catch (Exception e) {
                throw new ConfigException(name, value, e.getMessage());
            }
        }
    }

    public static enum RecordFormat {
        STRING,
        JSON;

        public static RecordFormat valueOfIgnoreCase(String value) {
            return Arrays.stream(RecordFormat.values())
                    .filter(rf -> rf.toString().equalsIgnoreCase(value))
                    .findFirst()
                    .orElseThrow(
                            () ->
                                    new IllegalArgumentException(
                                            String.format(
                                                    "Record format '%s' not found (%s)",
                                                    value, RecordFormat.asStringList())));
        }

        public String toString() {
            return super.toString().toLowerCase(Locale.getDefault());
        }

        public static List<String> asStringList() {
            return Arrays.stream(RecordFormat.values())
                    .map(RecordFormat::toString)
                    .collect(Collectors.toList());
        }
    }
}

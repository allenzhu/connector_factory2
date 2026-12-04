package io.automq.connect.operations.http.operation;

import io.automq.connect.operations.OperationConfig;
import io.automq.connect.operations.http.client.HttpClientConfig;
import io.automq.connect.utils.ConfigKeys;
import io.automq.connect.utils.Strings;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.validators.Validators;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.config.types.Password;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class HttpOperationConfig extends OperationConfig implements HttpClientConfig {
    public static final String ENTITY_NAMES = "entity.names";
    private static final String ENTITY_NAMES_DISPLAY = "Entity Names";
    private static final String ENTITY_NAMES_SIZE_DOC =
            "The entities that are to be extracted and written to Kafka.";
    public static final String SERVICE_URL = "url";
    private static final String SERVICE_URL_DOC = "Service URL.";
    private static final String SERVICE_URL_DISPLAY = "Service URL";
    public static final String SSL_ENABLED = "https.ssl.enabled";
    private static final String SSL_ENABLED_DOC =
            "Whether or not to connect to the endpoint via SSL.";
    private static final String SSL_ENABLED_DISPLAY = "SSL enabled";
    public static final boolean SSL_ENABLED_DEFAULT = false;
    public static final String PROXY_HOST = "http.proxy.host";
    private static final String PROXY_HOST_DOC = "The host or ip of the http proxy.";
    private static final String PROXY_HOST_DISPLAY = "Proxy host";
    public static final String PROXY_HOST_DEFAULT = "";
    public static final String PROXY_PORT = "http.proxy.port";
    private static final String PROXY_PORT_DOC = "The port number of the http proxy.";
    private static final String PROXY_PORT_DISPLAY = "Proxy port";
    public static final int PROXY_PORT_DEFAULT = 0;
    public static final String PROXY_USER = "http.proxy.user";
    private static final String PROXY_USER_DOC =
            "The username to be used when authenticating with the http proxy.";
    private static final String PROXY_USER_DISPLAY = "Proxy username";
    public static final String PROXY_USER_DEFAULT = "";
    public static final String PROXY_PASSWORD = "http.proxy.password";
    private static final String PROXY_PASSWORD_DOC =
            "The password to be used when authenticating with the http proxy.";
    private static final String PROXY_PASSWORD_DISPLAY = "Proxy password";
    public static final String PROXY_PASSWORD_DEFAULT = "";
    public static final String DISALLOW_LOCAL_IPS = "connection.disallow.local.ips";
    private static final String DISALLOW_LOCAL_IPS_DOC =
            "Disallow local IP addresses after DNS resolution.";
    private static final String DISALLOW_LOCAL_IPS_DISPLAY = "Disallow local IP addresses";
    public static final boolean DISALLOW_LOCAL_IPS_DEFAULT = false;
    public static final String DISALLOW_PRIVATE_IPS = "connection.disallow.private.ips";
    private static final String DISALLOW_PRIVATE_IPS_DOC =
            "Disallow private IP addresses after DNS resolution.";
    private static final String DISALLOW_PRIVATE_IPS_DISPLAY = "Disallow private IP addresses";
    public static final boolean DISALLOW_PRIVATE_IPS_DEFAULT = false;
    public static final String DISALLOW_CLASS_E_IPS = "connection.disallow.class.e.ips";
    private static final String DISALLOW_CLASS_E_IPS_DOC =
            "Disallow Class E IP addresses after DNS resolution.";
    private static final String DISALLOW_CLASS_E_IPS_DISPLAY = "Disallow class E IP addresses";
    public static final boolean DISALLOW_CLASS_E_IPS_DEFAULT = false;
    public static final String DISALLOW_CIDR_RANGES = "connection.disallow.cidr.ranges";
    private static final String DISALLOW_CIDR_RANGES_DOC =
            "Disallow IP addresses from the configured CIDR ranges after DNS resolution.";
    private static final String DISALLOW_CIDR_RANGES_DISPLAY = "Disallow CIDR ranges";
    public static final String DISALLOW_CIDR_RANGES_DEFAULT = "";
    public static final String ALLOW_CIDR_RANGES = "connection.allow.cidr.ranges";
    private static final String ALLOW_CIDR_RANGES_DOC =
            "Allow IP addresses from the configured CIDR ranges after DNS resolution.";
    private static final String ALLOW_CIDR_RANGES_DISPLAY = "Allow CIDR ranges";
    public static final String ALLOW_CIDR_RANGES_DEFAULT = "";
    public static final String AUTH_TYPE = "auth.type";
    private static final String AUTH_TYPE_DOC =
            "Authentication type of the endpoint. Valid values are ``none``, ``basic``, ``oauth2``,"
                + " ``bearer`` (Client Credentials grant type only).";
    private static final String AUTH_TYPE_DISPLAY = "Endpoint Authentication type";
    public static final String AUTH_TYPE_DEFAULT = AuthType.NONE.toString().toLowerCase();
    public static final String AUTH_USERNAME = "connection.user";
    private static final String AUTH_USERNAME_DOC =
            "The username to be used with an endpoint requiring authentication.";
    private static final String AUTH_USERNAME_DISPLAY = "Auth username";
    public static final String AUTH_USERNAME_DEFAULT = "";
    public static final String AUTH_PASSWORD = "connection.password";
    private static final String AUTH_PASSWORD_DOC =
            "The password to be used with an endpoint requiring authentication.";
    private static final String AUTH_PASSWORD_DISPLAY = "Auth password";
    public static final String AUTH_PASSWORD_DEFAULT = "";
    public static final String BEARER_AUTH_TOKEN = "bearer.token";
    private static final String BEARER_AUTH_TOKEN_DOC =
            "The bearer authentication token to be used when ``auth.type=bearer``. The supplied"
                + " token will be used as the value of ``Authorization`` header in HTTP requests.";
    private static final String BEARER_AUTH_TOKEN_DISPLAY = "Bearer token";
    public static final String BEARER_AUTH_TOKEN_DEFAULT = "";
    public static final String OAUTH_TOKEN_URL = "oauth2.token.url";
    private static final String OAUTH_TOKEN_URL_DOC =
            "The URL to be used for fetching OAUTH2 token. Client Credentials is the only supported"
                + " grant type.";
    private static final String OAUTH_TOKEN_URL_DISPLAY = "oauth2 token url";
    public static final String OAUTH_TOKEN_URL_DEFAULT = "";
    public static final String OAUTH_CLIENT_ID = "oauth2.client.id";
    private static final String OAUTH_CLIENT_ID_DOC =
            "The client id used when fetching OAuth2 token";
    private static final String OAUTH_CLIENT_ID_DISPLAY = "OAuth2 client id";
    public static final String OAUTH_CLIENT_ID_DEFAULT = "";
    public static final String OAUTH_CLIENT_SECRET = "oauth2.client.secret";
    private static final String OAUTH_CLIENT_SECRET_DOC =
            "The secret used when fetching OAuth2 token";
    private static final String OAUTH_CLIENT_SECRET_DISPLAY = "OAuth2 secret";
    public static final String OAUTH_CLIENT_SECRET_DEFAULT = "";
    public static final String OAUTH_TOKEN_PROPERTY = "oauth2.token.property";
    private static final String OAUTH_TOKEN_PROPERTY_DOC =
            "The name of the property containing the OAuth2 token returned by the http proxy."
                + " Default value is ``access_token``.";
    private static final String OAUTH_TOKEN_PROPERTY_DISPLAY = "OAuth2 token property name";
    public static final String OAUTH_TOKEN_PROPERTY_DEFAULT = "access_token";
    public static final String OAUTH_CLIENT_SCOPE = "oauth2.client.scope";
    public static final String OAUTH_CLIENT_SCOPE_DEFAULT = "any";
    private static final String OAUTH_CLIENT_SCOPE_DOC =
            "The scope parameter sent to the service when fetching OAuth2 token.";
    private static final String OAUTH_CLIENT_SCOPE_DISPLAY = "OAuth2 scope";
    public static final String OAUTH_CLIENT_MODE = "oauth2.client.mode";
    public static final String OAUTH_CLIENT_MODE_DEFAULT =
            OAuthClientMode.HEADER.toString().toLowerCase();
    private static final String OAUTH_CLIENT_MODE_DOC =
            "Specifies how to encode ``client_id`` and ``client_secret`` in the OAuth2"
                + " authorization request. If set to ``header``, the credentials are encoded as an"
                + " ``'Authorization: Basic <base-64 encoded client_id:client_secret>'`` HTTP"
                + " header. If set to 'url', then ``client_id`` and ``client_secret`` are sent as"
                + " URL encoded parameters.";
    public static final String OAUTH_CLIENT_MODE_DISPLAY = "OAuth2 client mode";
    public static final String CONNECTION_SSL_CONFIG_PREFIX = "https.";
    public static final ConfigDef.Recommender OAUTH_RECOMMENDER =
            Recommenders.visibleIf(
                    (String) "auth.type",
                    value -> AuthType.OAUTH2.name().equalsIgnoreCase(value.toString()));
    public static final ConfigDef.Recommender BASIC_RECOMMENDER =
            Recommenders.visibleIf(
                    (String) "auth.type",
                    value -> AuthType.BASIC.name().equalsIgnoreCase(value.toString()));
    public static final ConfigDef.Recommender BEARER_RECOMMENDER =
            Recommenders.visibleIf(
                    (String) "auth.type",
                    value -> AuthType.BEARER.name().equalsIgnoreCase(value.toString()));
    private final String serviceUrl = this.getString("url");
    private final List<String> entityNames =
            Collections.unmodifiableList(this.getList("entity.names"));
    private final String proxyHost;
    private final int proxyPort;
    private final String proxyUser;
    private final Password proxyPassword;
    private final AuthType authType;
    private final String authUsername;
    private final Password authPassword;
    private final Password bearerAuthToken;
    private final String oauthTokenUrl;
    private final String oauthClientId;
    private final Password oauthClientSecret;
    private final String oauthTokenProperty;
    private final String oauthClientScope;
    private final OAuthClientMode oauthClientSendMode;
    private final boolean sslEnabled = this.getBoolean("https.ssl.enabled");
    private final boolean disallowLocalIps = this.getBoolean("connection.disallow.local.ips");
    private final boolean disallowPrivateIps = this.getBoolean("connection.disallow.private.ips");
    private final boolean disallowClassEIps = this.getBoolean("connection.disallow.class.e.ips");
    private final List<String> disallowedCidrRanges =
            this.getList("connection.disallow.cidr.ranges");
    private final List<String> allowedCidrRanges = this.getList("connection.allow.cidr.ranges");
    private final String sslProtocol;
    private final String keystoreType;
    private final String keystoreLocation;
    private final Password keystorePassword;
    private final Password keyPassword;
    private final String truststoreLocation;
    private final Password truststorePassword;

    public static ConfigKeys config() {
        ConfigKeys keys = new ConfigKeys();
        HttpOperationConfig.addServiceUrl(keys, "Service");
        HttpOperationConfig.addEntities(keys, "Service");
        HttpOperationConfig.addIpRestrictionConfigs(keys, "Connection");
        HttpOperationConfig.addProxy(keys, "Proxy");
        OperationConfig.addLimits((ConfigKeys) keys, (String) "Limits");
        OperationConfig.addRetries((ConfigKeys) keys, (String) "Retries");
        HttpOperationConfig.addAuthorization(keys, "Authorization");
        HttpOperationConfig.addSslSupport(keys, "SSL");
        return keys;
    }

    public static void addServiceUrl(ConfigKeys configKeys, String groupName) {
        configKeys
                .define(SERVICE_URL, ConfigDef.Type.STRING)
                .noDefaultValue()
                .documentation(SERVICE_URL_DOC)
                .displayName(SERVICE_URL_DISPLAY)
                .validator(
                        (ConfigDef.Validator)
                                Validators.validUri((String[]) new String[] {"http", "https"}))
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.LONG)
                .end();
    }

    public static void addIpRestrictionConfigs(ConfigKeys configKeys, String groupName) {
        configKeys
                .define(DISALLOW_LOCAL_IPS, ConfigDef.Type.BOOLEAN)
                .internal(true)
                .defaultValue((Object) false)
                .documentation(DISALLOW_LOCAL_IPS_DOC)
                .displayName(DISALLOW_LOCAL_IPS_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.SHORT)
                .end();
        configKeys
                .define(DISALLOW_PRIVATE_IPS, ConfigDef.Type.BOOLEAN)
                .internal(true)
                .defaultValue((Object) false)
                .documentation(DISALLOW_PRIVATE_IPS_DOC)
                .displayName(DISALLOW_PRIVATE_IPS_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.SHORT)
                .end();
        configKeys
                .define(DISALLOW_CLASS_E_IPS, ConfigDef.Type.BOOLEAN)
                .internal(true)
                .defaultValue((Object) false)
                .documentation(DISALLOW_CLASS_E_IPS_DOC)
                .displayName(DISALLOW_CLASS_E_IPS_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.SHORT)
                .end();
        configKeys
                .define(DISALLOW_CIDR_RANGES, ConfigDef.Type.LIST)
                .internal(true)
                .defaultValue((Object) "")
                .documentation(DISALLOW_CIDR_RANGES_DOC)
                .displayName(DISALLOW_CIDR_RANGES_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.SHORT)
                .end();
        configKeys
                .define(ALLOW_CIDR_RANGES, ConfigDef.Type.LIST)
                .internal(true)
                .defaultValue((Object) "")
                .documentation(ALLOW_CIDR_RANGES_DOC)
                .displayName(ALLOW_CIDR_RANGES_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.SHORT)
                .end();
    }

    public static void addEntities(ConfigKeys configKeys, String groupName) {
        configKeys
                .define(ENTITY_NAMES, ConfigDef.Type.LIST)
                .noDefaultValue()
                .documentation(ENTITY_NAMES_SIZE_DOC)
                .displayName(ENTITY_NAMES_DISPLAY)
                .validator((ConfigDef.Validator) Validators.nonEmptyString())
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.LONG)
                .end();
    }

    public static void addProxy(ConfigKeys configKeys, String groupName) {
        configKeys
                .define(PROXY_HOST, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .documentation(PROXY_HOST_DOC)
                .displayName(PROXY_HOST_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .end();
        configKeys
                .define(PROXY_PORT, ConfigDef.Type.INT)
                .defaultValue((Object) 0)
                .documentation(PROXY_PORT_DOC)
                .displayName(PROXY_PORT_DISPLAY)
                .validator((ConfigDef.Validator) Validators.between((Number) 0, (Number) 65535))
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.SHORT)
                .end();
        configKeys
                .define(PROXY_USER, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .documentation(PROXY_USER_DOC)
                .displayName(PROXY_USER_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .end();
        configKeys
                .define(PROXY_PASSWORD, ConfigDef.Type.PASSWORD)
                .defaultValue((Object) "")
                .documentation(PROXY_PASSWORD_DOC)
                .displayName(PROXY_PASSWORD_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .end();
    }

    public static void addAuthorization(ConfigKeys configKeys, String groupName) {
        configKeys
                .define(AUTH_TYPE, ConfigDef.Type.STRING)
                .defaultValue((Object) AUTH_TYPE_DEFAULT)
                .documentation(AUTH_TYPE_DOC)
                .displayName(AUTH_TYPE_DISPLAY)
                .defaultValue((Object) AUTH_TYPE_DEFAULT)
                .validator((ConfigDef.Validator) Validators.oneOf(AuthType.class))
                .recommender(Recommenders.enumValues(AuthType.class, new AuthType[0]))
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .end();
        configKeys
                .define(AUTH_USERNAME, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .documentation(AUTH_USERNAME_DOC)
                .displayName(AUTH_USERNAME_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .dependsUpon(AUTH_TYPE)
                .recommender(BASIC_RECOMMENDER)
                .end();
        configKeys
                .define(AUTH_PASSWORD, ConfigDef.Type.PASSWORD)
                .defaultValue((Object) "")
                .documentation(AUTH_PASSWORD_DOC)
                .displayName(AUTH_PASSWORD_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .dependsUpon(AUTH_TYPE)
                .recommender(BASIC_RECOMMENDER)
                .end();
        configKeys
                .define(BEARER_AUTH_TOKEN, ConfigDef.Type.PASSWORD)
                .defaultValue((Object) "")
                .documentation(BEARER_AUTH_TOKEN_DOC)
                .displayName(BEARER_AUTH_TOKEN_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .dependsUpon(AUTH_TYPE)
                .recommender(BEARER_RECOMMENDER)
                .end();
        configKeys
                .define(OAUTH_TOKEN_URL, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .documentation(OAUTH_TOKEN_URL_DOC)
                .displayName(OAUTH_TOKEN_URL_DISPLAY)
                .validator(
                        (ConfigDef.Validator)
                                Validators.nullOrBlank()
                                        .or(
                                                (ConfigDef.Validator)
                                                        Validators.validUri(
                                                                (String[])
                                                                        new String[] {
                                                                            "http", "https"
                                                                        })))
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .dependsUpon(AUTH_TYPE)
                .recommender(OAUTH_RECOMMENDER)
                .end();
        configKeys
                .define(OAUTH_CLIENT_ID, ConfigDef.Type.STRING)
                .defaultValue((Object) "")
                .documentation(OAUTH_CLIENT_ID_DOC)
                .displayName(OAUTH_CLIENT_ID_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .dependsUpon(AUTH_TYPE)
                .recommender(OAUTH_RECOMMENDER)
                .end();
        configKeys
                .define(OAUTH_CLIENT_SECRET, ConfigDef.Type.PASSWORD)
                .defaultValue((Object) "")
                .documentation(OAUTH_CLIENT_SECRET_DOC)
                .displayName(OAUTH_CLIENT_SECRET_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .dependsUpon(AUTH_TYPE)
                .recommender(OAUTH_RECOMMENDER)
                .end();
        configKeys
                .define(OAUTH_TOKEN_PROPERTY, ConfigDef.Type.STRING)
                .defaultValue((Object) OAUTH_TOKEN_PROPERTY_DEFAULT)
                .documentation(OAUTH_TOKEN_PROPERTY_DOC)
                .displayName(OAUTH_TOKEN_PROPERTY_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.MEDIUM)
                .dependsUpon(AUTH_TYPE)
                .recommender(OAUTH_RECOMMENDER)
                .end();
        configKeys
                .define(OAUTH_CLIENT_MODE, ConfigDef.Type.STRING)
                .defaultValue((Object) OAUTH_CLIENT_MODE_DEFAULT)
                .documentation(OAUTH_CLIENT_MODE_DOC)
                .displayName(OAUTH_CLIENT_MODE_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.LOW)
                .width(ConfigDef.Width.SHORT)
                .validator((ConfigDef.Validator) Validators.oneOf(OAuthClientMode.class))
                .dependsUpon(AUTH_TYPE)
                .recommender(OAUTH_RECOMMENDER)
                .end();
        configKeys
                .define(OAUTH_CLIENT_SCOPE, ConfigDef.Type.STRING)
                .defaultValue((Object) OAUTH_CLIENT_SCOPE_DEFAULT)
                .documentation(OAUTH_CLIENT_SCOPE_DOC)
                .displayName(OAUTH_CLIENT_SCOPE_DISPLAY)
                .importance(ConfigDef.Importance.LOW)
                .width(ConfigDef.Width.SHORT)
                .dependsUpon(AUTH_TYPE)
                .recommender(OAUTH_RECOMMENDER)
                .end();
    }

    public static void addSslSupport(ConfigKeys configKeys, String groupName) {
        configKeys
                .define(SSL_ENABLED, ConfigDef.Type.BOOLEAN)
                .defaultValue((Object) false)
                .documentation(SSL_ENABLED_DOC)
                .displayName(SSL_ENABLED_DISPLAY)
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.SHORT)
                .end();
        ConfigDef sslConfigDef = new ConfigDef();
        SslConfigs.addClientSslSupport((ConfigDef) sslConfigDef);
        ConfigDef.Recommender sslEnabledRecommender =
                Recommenders.visibleIf((String) SSL_ENABLED, value -> Boolean.TRUE.equals(value));
        ConfigKeys sslKeys = new ConfigKeys();
        sslKeys.defineAll(sslConfigDef);
        sslKeys.alter(key -> key.group(groupName).recommender(sslEnabledRecommender));
        sslKeys.renameAll(oldName -> CONNECTION_SSL_CONFIG_PREFIX + oldName);
        configKeys.defineAll(sslKeys);
        configKeys.define(SSL_ENABLED).dependents(new ArrayList(sslKeys.keyNames()));
    }

    public HttpOperationConfig(Map<?, ?> originals) {
        this(HttpOperationConfig.config().toConfigDef(), originals);
    }

    protected HttpOperationConfig(ConfigDef configDef, Map<?, ?> originals) {
        super(configDef, originals);
        this.proxyHost = this.getString(PROXY_HOST);
        this.proxyPort = this.getInt(PROXY_PORT);
        this.proxyUser = this.getString(PROXY_USER);
        this.proxyPassword = this.getPassword(PROXY_PASSWORD);
        this.authType = AuthType.valueOf(this.getString(AUTH_TYPE).toUpperCase());
        this.authUsername = this.getString(AUTH_USERNAME);
        this.authPassword = this.getPassword(AUTH_PASSWORD);
        this.bearerAuthToken = this.getPassword(BEARER_AUTH_TOKEN);
        this.oauthTokenUrl = this.getString(OAUTH_TOKEN_URL);
        this.oauthClientId = this.getString(OAUTH_CLIENT_ID);
        this.oauthClientSecret = this.getPassword(OAUTH_CLIENT_SECRET);
        this.oauthTokenProperty = this.getString(OAUTH_TOKEN_PROPERTY);
        this.oauthClientScope = this.getString(OAUTH_CLIENT_SCOPE);
        this.oauthClientSendMode =
                OAuthClientMode.valueOf(this.getString(OAUTH_CLIENT_MODE).toUpperCase());
        this.sslProtocol = this.getString("https.ssl.protocol");
        this.keystoreType = this.getString("https.ssl.keystore.type");
        this.keystoreLocation = this.getString("https.ssl.keystore.location");
        this.keystorePassword = this.getPassword("https.ssl.keystore.password");
        this.keyPassword = this.getPassword("https.ssl.key.password");
        this.truststoreLocation = this.getString("https.ssl.truststore.location");
        this.truststorePassword = this.getPassword("https.ssl.truststore.password");
    }

    public String serviceUrl() {
        return this.serviceUrl;
    }

    public List<String> entityNames() {
        return this.entityNames;
    }

    @Override
    public String proxyHost() {
        return this.proxyHost;
    }

    @Override
    public int proxyPort() {
        return this.proxyPort;
    }

    @Override
    public String proxyUser() {
        return this.proxyUser;
    }

    @Override
    public Password proxyPassword() {
        return this.proxyPassword;
    }

    public AuthType authType() {
        return this.authType;
    }

    public String authUsername() {
        return this.authUsername;
    }

    public Password authPassword() {
        return this.authPassword;
    }

    public Password bearerAuthToken() {
        return this.bearerAuthToken;
    }

    public String oauthTokenUrl() {
        return this.oauthTokenUrl;
    }

    public String oauthClientId() {
        return this.oauthClientId;
    }

    public Password oauthClientSecret() {
        return this.oauthClientSecret;
    }

    public String oauthTokenProperty() {
        return this.oauthTokenProperty;
    }

    public String oauthClientScope() {
        return this.oauthClientScope;
    }

    public OAuthClientMode oauthClientSendMode() {
        return this.oauthClientSendMode;
    }

    @Override
    public boolean isSslEnabled() {
        return this.sslEnabled;
    }

    @Override
    public boolean disallowLocalIps() {
        return this.disallowLocalIps;
    }

    @Override
    public boolean disallowPrivateIps() {
        return this.disallowPrivateIps;
    }

    @Override
    public boolean disallowClassEIps() {
        return this.disallowClassEIps;
    }

    @Override
    public List<String> disallowedCidrRanges() {
        return this.disallowedCidrRanges;
    }

    @Override
    public List<String> allowedCidrRanges() {
        return this.allowedCidrRanges;
    }

    @Override
    public String keystoreType() {
        return this.keystoreType;
    }

    @Override
    public String keystoreLocation() {
        return this.keystoreLocation;
    }

    @Override
    public String truststoreLocation() {
        return this.truststoreLocation;
    }

    @Override
    public Password keyPassword() {
        return this.keyPassword;
    }

    @Override
    public Password keystorePassword() {
        return this.keystorePassword;
    }

    @Override
    public Password truststorePassword() {
        return this.truststorePassword;
    }

    @Override
    public boolean isKeystoreConfigured() {
        return !Strings.isNullOrEmpty((String) this.keystoreLocation)
                && !Objects.isNull(this.keystorePassword)
                && !Objects.isNull(this.keyPassword);
    }

    @Override
    public boolean isTruststoreConfigured() {
        return !Strings.isNullOrEmpty((String) this.truststoreLocation)
                && !Objects.isNull(this.truststorePassword);
    }

    @Override
    public String sslProtocol() {
        return this.sslProtocol;
    }
}

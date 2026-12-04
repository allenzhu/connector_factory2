package io.automq.connect.http;

import io.automq.connect.http.config.HttpSinkConfig;
import io.automq.connect.http.writer.AuthHandlerFactory;
import io.automq.connect.http.writer.HttpClientFactory;
import io.automq.connect.utils.validators.all.ConfigValidation;
import io.automq.connect.utils.validators.all.ConfigValidationResult;

import org.apache.http.HttpRequest;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.kafka.common.config.types.Password;
import org.jose4j.jwt.JwtClaims;
import org.jose4j.jwt.consumer.InvalidJwtException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateException;
import java.util.Enumeration;
import java.util.Map;

public class Oauth2JwtValidator implements ConfigValidation.ConfigValidator {
    private static final Logger log = LoggerFactory.getLogger(OAuth2Validator.class);
    static final String INCOMPATIBLE_AUTH_MODE_ERROR =
            "JWT tokens can be added only when 'oauth2.client.auth.mode' is set to url";
    static final String UNSUPPORTED_KEYSTORE_TYPE_ERROR =
            "Invalid/Unsupported keystore. Ensure valid keystore type is configured";
    static final String INVALID_KEYSTORE_PATH_ERROR =
            "Unable to load configured keystore. Ensure valid keystore location is provided";
    static final String INVALID_KEYSTORE_ERROR = "Invalid keystore found. Ensure the file is valid";
    static final String KEYSTORE_LOADING_ERROR =
            "Error loading keystore. Ensure that configured keystore and password are valid";
    static final String INVALID_CLAIMSET_ERROR =
            "Failed to parse claimset. Ensure it is a valid json";
    static final String MULTIPLE_KEYS_FOUND_ERROR =
            "More than one private key found in the configured keystore. This option is"
                    + " unsupported";
    static final String NO_KEY_FOUND_ERROR =
            "The given keystore contains no key entry, expecting one";
    static final String TOKEN_REQUEST_FAILED =
            "Failed to get access token. Ensure all configs to get token are valid and has required"
                    + " permissions to get token";
    private final Map<String, ?> originalConfigs;

    public Oauth2JwtValidator(Map<String, ?> originalConfigs) {
        this.originalConfigs = originalConfigs;
    }

    public void ensureValid(
            Map<String, Object> map, ConfigValidationResult configValidationResult) {
        if (!((Boolean) map.get("oauth2.jwt.enabled")).booleanValue()) {
            return;
        }
        if (!"url".equals(map.get("oauth2.client.auth.mode"))) {
            this.logAndRecordErrors(
                    configValidationResult,
                    null,
                    INCOMPATIBLE_AUTH_MODE_ERROR,
                    "oauth2.jwt.enabled",
                    "oauth2.client.auth.mode");
            return;
        }
        if (!this.validateKeystore(map, configValidationResult)) {
            return;
        }
        if (!this.validateClaimSet(map, configValidationResult)) {
            return;
        }
        this.validateFetchToken(configValidationResult);
    }

    private boolean validateKeystore(Map<String, Object> map, ConfigValidationResult result) {
        try {
            KeyStore keystore = KeyStore.getInstance((String) map.get("oauth2.jwt.keystore.type"));
            String password =
                    map.get("oauth2.jwt.keystore.password") != null
                            ? ((Password) map.get("oauth2.jwt.keystore.password")).value()
                            : "";
            keystore.load(
                    new FileInputStream((String) map.get("oauth2.jwt.keystore.path")),
                    password.toCharArray());
            return this.validatePrivateKeyExists(keystore, result);
        } catch (KeyStoreException e) {
            this.logAndRecordErrors(
                    result, e, UNSUPPORTED_KEYSTORE_TYPE_ERROR, "oauth2.jwt.keystore.type");
        } catch (FileNotFoundException e) {
            this.logAndRecordErrors(
                    result, e, INVALID_KEYSTORE_PATH_ERROR, "oauth2.jwt.keystore.path");
        } catch (NoSuchAlgorithmException | CertificateException e) {
            this.logAndRecordErrors(result, e, INVALID_KEYSTORE_ERROR, "oauth2.jwt.keystore.path");
        } catch (IOException e) {
            this.logAndRecordErrors(
                    result,
                    e,
                    KEYSTORE_LOADING_ERROR,
                    "oauth2.jwt.keystore.path",
                    "oauth2.jwt.keystore.password");
        }
        return false;
    }

    private boolean validateClaimSet(Map<String, Object> map, ConfigValidationResult result) {
        try {
            JwtClaims.parse((String) ((String) map.get("oauth2.jwt.claimset")));
            return true;
        } catch (InvalidJwtException e) {
            this.logAndRecordErrors(
                    result,
                    (Exception) ((Object) e),
                    INVALID_CLAIMSET_ERROR,
                    "oauth2.jwt.claimset");
            return false;
        }
    }

    private boolean validatePrivateKeyExists(KeyStore keyStore, ConfigValidationResult result) {
        try {
            Enumeration<String> aliases = keyStore.aliases();
            String alias = null;
            while (aliases.hasMoreElements()) {
                String tmp = aliases.nextElement();
                if (!keyStore.isKeyEntry(tmp)) continue;
                if (alias == null) {
                    alias = tmp;
                    continue;
                }
                this.logAndRecordErrors(
                        result, null, MULTIPLE_KEYS_FOUND_ERROR, "oauth2.jwt.keystore.path");
                return false;
            }
            if (alias == null) {
                this.logAndRecordErrors(
                        result, null, NO_KEY_FOUND_ERROR, "oauth2.jwt.keystore.path");
                return false;
            }
            return true;
        } catch (KeyStoreException e) {
            this.logAndRecordErrors(result, e, INVALID_KEYSTORE_ERROR, "oauth2.jwt.keystore.path");
            return false;
        }
    }

    private void validateFetchToken(ConfigValidationResult result) {
        HttpSinkConfig config = new HttpSinkConfig(this.originalConfigs);
        HttpPost request = new HttpPost();
        try (CloseableHttpClient httpClient = new HttpClientFactory(config).createClient();) {
            AuthHandlerFactory.AuthHandler handler =
                    AuthHandlerFactory.createAuthFactory(config, httpClient);
            handler.configureAuthentication(new HttpRequest[]{request});
        } catch (IOException | RuntimeException e) {
            this.logAndRecordErrors(
                    result,
                    e,
                    TOKEN_REQUEST_FAILED,
                    "oauth2.token.url",
                    "oauth2.jwt.claimset",
                    "oauth2.client.scope");
        }
    }

    private void logAndRecordErrors(
            ConfigValidationResult result, Exception e, String error, String... configs) {
        log.error(error, (Throwable) e);
        result.recordErrors(error, configs);
    }
}

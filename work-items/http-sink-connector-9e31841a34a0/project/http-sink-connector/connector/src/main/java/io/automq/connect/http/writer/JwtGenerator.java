package io.automq.connect.http.writer;

import com.google.gson.Gson;

import io.automq.connect.http.config.HttpSinkConfig;

import org.apache.kafka.connect.errors.ConnectException;
import org.jose4j.jws.JsonWebSignature;
import org.jose4j.jwt.NumericDate;
import org.jose4j.lang.JoseException;

import java.io.FileInputStream;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.util.Enumeration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public class JwtGenerator {
    private final SignatureAlgorithm algorithm;
    private final String claimSet;
    PrivateKey key;
    private static final int JWT_EXPIRY_IN_MINUTES = 5;

    JwtGenerator(HttpSinkConfig config) {
        try {
            this.key = this.getPrivateKey(config);
            this.algorithm = SignatureAlgorithm.valueOf(config.getOauthJwtSignatureAlgorithm());
            this.claimSet = config.getOauthJwtClaimset();
        } catch (IOException | GeneralSecurityException e) {
            throw new ConnectException(
                    "Failed to extract key from configured store", (Throwable) e);
        }
    }

    public String generate() {
        try {
            JsonWebSignature jws = new JsonWebSignature();
            jws.setPayload(this.claimset());
            jws.setKey((Key) this.key);
            jws.setAlgorithmHeaderValue(this.algorithm.toString());
            return jws.getCompactSerialization();
        } catch (JoseException e) {
            throw new ConnectException("Failed to generate jwt", (Throwable) e);
        }
    }

    String claimset() {
        Gson gson = new Gson();
        Map element = (Map) gson.fromJson(this.claimSet, Map.class);
        long now = System.currentTimeMillis();
        element.put("iat", NumericDate.fromMilliseconds((long) now).getValue());
        element.put(
                "exp",
                NumericDate.fromMilliseconds((long) (now + TimeUnit.MINUTES.toMillis(5L)))
                        .getValue());
        element.put("jti", String.valueOf(UUID.randomUUID()));
        return gson.toJsonTree((Object) element).toString();
    }

    PrivateKey getPrivateKey(HttpSinkConfig config) throws GeneralSecurityException, IOException {
        KeyStore keystore = KeyStore.getInstance(config.getOauthJwtKeystoreType());
        keystore.load(
                new FileInputStream(config.getOauthJwtKeystorePath()),
                config.getOauthJwtKeystorePassword().toCharArray());
        Enumeration<String> aliases = keystore.aliases();
        String alias = null;
        while (aliases.hasMoreElements()) {
            String tmp = aliases.nextElement();
            if (!keystore.isKeyEntry(tmp)) continue;
            alias = tmp;
            break;
        }
        return (PrivateKey)
                keystore.getKey(alias, config.getOauthJwtKeystorePassword().toCharArray());
    }
}

package io.automq.connect.cloud.storage.source.util;

import org.apache.commons.codec.digest.DigestUtils;

import java.util.Base64;

public class MD5DigestUtils {
    public static String calculateBase64EncodedMd5(String key) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("Key cannot be null or empty");
        }
        try {
            byte[] keyBytes = Base64.getDecoder().decode(key);
            byte[] md5HashBytes = DigestUtils.md5((byte[]) keyBytes);
            return Base64.getEncoder().encodeToString(md5HashBytes);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid base64-encoded key", e);
        }
    }
}

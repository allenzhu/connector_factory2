package io.automq.connect.utils.gcp;

import com.google.auth.oauth2.ServiceAccountCredentials;
import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;

public class GcpCredentials {
    static final URI DEFAULT_TOKEN_SERVER_URI = URI.create("https://oauth2.googleapis.com/token");

    public static ServiceAccountCredentials fromJson(String credsJson) throws IOException {
        if (credsJson == null || credsJson.isEmpty()) {
            throw new IOException("Credentials JSON must not be null or empty");
        }
        try (ByteArrayInputStream stream = new ByteArrayInputStream(credsJson.getBytes(StandardCharsets.UTF_8));) {
            ServiceAccountCredentials serviceAccountCredentials = GcpCredentials.fromStreamWithSafeTokenUri(stream);
            return serviceAccountCredentials;
        }
    }

    public static ServiceAccountCredentials fromFile(String filePath) throws IOException {
        if (filePath == null || filePath.isEmpty()) {
            throw new IOException("Credentials file path must not be null or empty");
        }
        try (FileInputStream stream = new FileInputStream(filePath);) {
            ServiceAccountCredentials serviceAccountCredentials = GcpCredentials.fromStreamWithSafeTokenUri(stream);
            return serviceAccountCredentials;
        }
    }

    private static ServiceAccountCredentials fromStreamWithSafeTokenUri(InputStream stream) throws IOException {
        ServiceAccountCredentials parsed = ServiceAccountCredentials.fromStream((InputStream)stream);
        return parsed.toBuilder().setTokenServerUri(DEFAULT_TOKEN_SERVER_URI).build();
    }
}

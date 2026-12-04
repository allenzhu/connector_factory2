package io.automq.connect.gcs.auth;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.gax.core.CredentialsProvider;
import com.google.auth.oauth2.GoogleCredentials;
import io.confluent.connect.storage.common.util.StringUtils;
import io.automq.connect.utils.gcp.GcpCredentials;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.common.Configurable;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DefaultSinkCredentialsProvider implements CredentialsProvider, Configurable {
    private static final Logger log = LoggerFactory.getLogger(DefaultSinkCredentialsProvider.class);
    public static final String CREDENTIALS_FILE_PATH = "credentials.path";
    public static final String CREDENTIALS_JSON = "credentials.json";
    private static final String GOOGLE_API_URL = "https://www.googleapis.com/auth/cloud-platform";
    public static final String GOOGLE_APPLICATION_CREDENTIALS = "GOOGLE_APPLICATION_CREDENTIALS";
    private Map<String, ?> configs;

    public void configure(Map<String, ?> configs) {
        this.configs = configs;
    }

    public GoogleCredentials getCredentials() {
        String pathToCredentials = (String)this.configs.get(CREDENTIALS_FILE_PATH);
        try {
            if (this.isValidJsonFile(pathToCredentials)) {
                log.info("Authenticating with credentials provided in JSON file.");
                return GcpCredentials.fromFile((String)pathToCredentials)
                                     .createScoped(Collections.singletonList(GOOGLE_API_URL));
            }
            if (StringUtils.isNotBlank((String)System.getenv(GOOGLE_APPLICATION_CREDENTIALS))) {
                log.info("Authenticating with filename provided in environment variable.");
                return GcpCredentials.fromFile((String)System.getenv(GOOGLE_APPLICATION_CREDENTIALS))
                                     .createScoped(Collections.singletonList(GOOGLE_API_URL));
            }
            if (StringUtils.isNotBlank((String)pathToCredentials)) {
                log.info("Authenticating with credentials provided in properties file.");
                return this.buildCredentialsFromProperties(pathToCredentials);
            }
            log.info("Authenticating with credentials provided as JSON value.");
            String credentials = (String)this.configs.get(CREDENTIALS_JSON);
            return GcpCredentials.fromJson((String)credentials).createScoped(Collections.singletonList(GOOGLE_API_URL));
        }
        catch (ConfigException | ConnectException c) {
            throw c;
        }
        catch (Exception e) {
            throw new ConnectException("Error obtaining credentials from default credential provider ", (Throwable)e);
        }
    }

    public Map<String, ?> getConfigs() {
        return this.configs;
    }

    private boolean isValidJsonFile(String pathToFile) {
        if (StringUtils.isBlank((String)pathToFile)) {
            return false;
        }
        try {
            ObjectMapper mapper = new ObjectMapper();
            mapper.readTree(DefaultSinkCredentialsProvider.readAllBytesFromFile(pathToFile));
            return true;
        }
        catch (IOException e) {
            log.debug("Unable to read JSON object from file at: " + pathToFile);
        }
        catch (Exception ex) {
            log.warn("Unexpected error while attempting to read from file at: " + pathToFile, (Throwable)ex);
        }
        return false;
    }

    private static String readAllBytesFromFile(String filePath) throws IOException {
        String content = "";
        try {
            content = new String(Files.readAllBytes(Paths.get(filePath, new String[0])), StandardCharsets.UTF_8.name());
        }
        catch (IOException e) {
            throw new IOException("Unable to read contents of credentials file at: " + filePath, e);
        }
        return content;
    }

    /*
     * Enabled aggressive block sorting
     * Enabled unnecessary exception pruning
     * Enabled aggressive exception aggregation
     */
    public GoogleCredentials buildCredentialsFromProperties(String pathToCredentials) throws IOException {
        Properties prop = new Properties();
        try (FileInputStream credentialsStream = new FileInputStream(pathToCredentials);) {
            prop.load(credentialsStream);
            String credentials = prop.getProperty("gcs.credentials.config");
            GoogleCredentials googleCredentials = GcpCredentials.fromJson((String)credentials)
                                                                .createScoped(Collections.singletonList(GOOGLE_API_URL));
            return googleCredentials;
        }
        catch (IOException e) {
            log.error("Unable to build credentials from properties file at: " + pathToCredentials, (Throwable)e);
            throw e;
        }
    }
}

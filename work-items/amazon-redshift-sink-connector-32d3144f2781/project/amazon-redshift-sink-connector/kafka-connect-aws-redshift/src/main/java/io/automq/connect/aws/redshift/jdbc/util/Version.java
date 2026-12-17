package io.automq.connect.aws.redshift.jdbc.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.util.Properties;

public class Version {
    private static final Logger log = LoggerFactory.getLogger(Version.class);
    private static final String PATH = "/kafka-connect-jdbc-version.properties";
    private static String version = "unknown";

    public static String getVersion() {
        return version;
    }

    static {
        try (InputStream stream =
            Version.class.getResourceAsStream("/kafka-connect-jdbc-version.properties")) {
            Properties props = new Properties();
            props.load(stream);
            version = props.getProperty("version", version).trim();
        } catch (Exception failure) {
            log.warn("Error while loading version:", failure);
        }
    }
}

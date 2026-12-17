package io.automq.connect.aws.redshift.jdbc.util;

import org.apache.kafka.common.Configurable;

import java.util.Map;

public class DefaultJdbcCredentialsProvider implements JdbcCredentialsProvider, Configurable {
    private static final String DB_USERNAME_CONFIG = "connection.user";
    private static final String DB_PASSWORD_CONFIG = "connection.password";
    String username;
    String password;

    @Override
    public JdbcCredentials getJdbcCredentials() {
        return new BasicJdbcCredentials(this.username, this.password);
    }

    public void configure(Map<String, ?> map) {
        this.username = (String) map.get("connection.user");
        this.password = (String) map.get("connection.password");
    }
}

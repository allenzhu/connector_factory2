package io.automq.connect.jdbc.util;

import java.util.Map;
import org.apache.kafka.common.Configurable;

public class DefaultJdbcCredentialsProvider implements JdbcCredentialsProvider, Configurable {

    private static final String DB_USERNAME_CONFIG = "connection.user";
    private static final String DB_PASSWORD_CONFIG = "connection.password";
    String username;
    String password;

    @Override
    public JdbcCredentials getJdbcCredentials() {
        return new BasicJdbcCredentials(username, password);
    }

    @Override
    public void configure(Map<String, ?> map) {
        username = (String) map.get(DB_USERNAME_CONFIG);
        password = (String) map.get(DB_PASSWORD_CONFIG);
    }
}

package io.automq.connect.aws.redshift.jdbc.util;

public class BasicJdbcCredentials implements JdbcCredentials {
    String username;
    String password;

    public BasicJdbcCredentials(String user, String password) {
        this.username = user;
        this.password = password;
    }

    @Override
    public String getUsername() {
        return this.username;
    }

    @Override
    public String getPassword() {
        return this.password;
    }
}

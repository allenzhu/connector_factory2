package io.automq.connect.jdbc.util;

public class BasicJdbcCredentials implements JdbcCredentials {

    String username;
    String password;

    public BasicJdbcCredentials(String user, String password) {
        this.username = user;
        this.password = password;
    }

    @Override
    public String getUsername() {
        return username;
    }

    @Override
    public String getPassword() {
        return password;
    }
}

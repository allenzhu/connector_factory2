package io.automq.connect.jdbc.util;

public interface JdbcCredentials {

    /**
     * @return Username to use for authentication to database
     */
    String getUsername();

    /**
     *
     * @return Password/Token to use for authentication to database
     */
    String getPassword();

}

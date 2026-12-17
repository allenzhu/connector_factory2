package io.automq.connect.aws.redshift.jdbc.util;

public interface JdbcCredentialsProvider {
    JdbcCredentials getJdbcCredentials();

    default void refresh() {
    }
}

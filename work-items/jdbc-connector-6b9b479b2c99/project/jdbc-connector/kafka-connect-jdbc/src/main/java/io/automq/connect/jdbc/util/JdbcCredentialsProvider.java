package io.automq.connect.jdbc.util;

public interface JdbcCredentialsProvider {

    /**
     * @return JdbcCredentials which caller can use for authentication purpose
     */
    JdbcCredentials getJdbcCredentials();

    /**
     * Instructs the provider to refresh or renew credentials.
     * Default behavior is no-op.
     */
    default void refresh() {
        // no need to refresh anything by default
    }
}

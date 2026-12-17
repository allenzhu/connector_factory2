package io.automq.connect.aws.redshift.jdbc.util;

import java.sql.Connection;
import java.sql.SQLException;

public interface ConnectionProvider extends AutoCloseable {
    Connection getConnection() throws SQLException;

    boolean isConnectionValid(Connection connection, int timeout) throws SQLException;

    @Override
    void close();

    default String identifier() {
        return this.toString();
    }
}

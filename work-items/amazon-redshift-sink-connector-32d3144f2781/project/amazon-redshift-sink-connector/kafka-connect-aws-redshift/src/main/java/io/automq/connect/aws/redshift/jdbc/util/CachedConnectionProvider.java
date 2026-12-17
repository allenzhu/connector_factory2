package io.automq.connect.aws.redshift.jdbc.util;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;

public class CachedConnectionProvider implements ConnectionProvider {
    private static final Logger log = LoggerFactory.getLogger(CachedConnectionProvider.class);
    private static final int VALIDITY_CHECK_TIMEOUT_S = 5;
    private final ConnectionProvider provider;
    private final int maxConnectionAttempts;
    private final long connectionRetryBackoff;
    private int count = 0;
    private Connection connection;
    private volatile boolean isRunning = true;

    public CachedConnectionProvider(
        ConnectionProvider provider, int maxConnectionAttempts, long connectionRetryBackoff) {
        this.provider = provider;
        this.maxConnectionAttempts = maxConnectionAttempts;
        this.connectionRetryBackoff = connectionRetryBackoff;
    }

    @Override
    public synchronized Connection getConnection() {
        log.debug("Trying to establish connection with the database.");

        try {
            if (this.connection == null) {
                this.newConnection();
            } else if (!this.isConnectionValid(this.connection, 5)) {
                log.info("The database connection is invalid. Reconnecting...");
                this.close();
                this.newConnection();
            }
        } catch (SQLException failure) {
            log.debug(
                "Could not establish connection with database.",
                LogUtil.redactSensitiveData(failure));
            throw new ConnectException(LogUtil.redactSensitiveData(failure));
        }

        log.debug("Database connection established.");
        return this.connection;
    }

    @Override
    public boolean isConnectionValid(Connection connection, int timeout) {
        try {
            return this.provider.isConnectionValid(connection, timeout);
        } catch (SQLException failure) {
            log.debug(
                "Unable to check if the underlying connection is valid",
                LogUtil.redactSensitiveData(failure));
            return false;
        }
    }

    private void newConnection() throws SQLException {
        int attempts = 0;

        while (this.isRunning) {
            try {
                this.count++;
                log.debug("Attempting to open connection #{} to {}", this.count, this.provider);
                this.connection = this.provider.getConnection();
                this.onConnect(this.connection);
                return;
            } catch (SQLException failure) {
                if (!this.isRunning || ++attempts >= this.maxConnectionAttempts) {
                    throw failure;
                }

                log.info(
                    "Unable to connect to database on attempt {}/{}. Will retry in {} ms.",
                    attempts,
                    this.maxConnectionAttempts,
                    this.connectionRetryBackoff,
                    LogUtil.redactSensitiveData(failure));

                try {
                    Thread.sleep(this.connectionRetryBackoff);
                } catch (InterruptedException ignored) {
                }
            }
        }
    }

    public void close(boolean stopping) {
        this.isRunning = !stopping;
        this.close();
    }

    @Override
    public synchronized void close() {
        if (this.connection != null) {
            try {
                log.debug("Closing connection #{} to {}", this.count, this.provider);
                this.connection.close();
            } catch (SQLException failure) {
                log.warn("Ignoring error closing connection", LogUtil.redactSensitiveData(failure));
            } finally {
                this.connection = null;
                this.provider.close();
            }
        }
    }

    @Override
    public String identifier() {
        return this.provider.identifier();
    }

    protected void onConnect(Connection connection) throws SQLException {
    }
}

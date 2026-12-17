package io.automq.connect.aws.redshift.validation;

import io.automq.connect.aws.redshift.RedshiftSinkConnectorConfig;
import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialects;
import io.automq.connect.aws.redshift.jdbc.dialect.RedshiftDatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkConfig;
import io.automq.connect.aws.redshift.jdbc.util.LogUtil;
import io.automq.connect.utils.validators.all.ConfigValidation;
import io.automq.connect.utils.validators.all.ConfigValidation.ConfigValidator;
import io.automq.connect.utils.validators.all.ConfigValidationResult;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public class RedshiftConfigValidation extends ConfigValidation {
    private static final Logger log = LoggerFactory.getLogger(RedshiftConfigValidation.class);
    private DatabaseDialect redshiftDatabaseDialect;
    private static final String INVALID_AUTH_SPEC_STATE_CODE = "28000";
    private static final String DATABASE_DOESNT_EXIST_CODE = "3D000";
    private static final String PUBLIC_SCHEMA_NAME = "public";
    private static final int SO_TIMEOUT_MS = 5000;
    public static final String INVALID_REDSHIFT_CREDENTIALS_MSG = "Invalid Redshift credentials";
    public static final String NOT_REACHABLE_MSG = "Redshift instance is not reachable";
    public static final String NOT_RESOLVABLE_MSG = "Redshift domain is not resolvable";
    public static final String INVALID_DATABASE_NAME_MSG = "Invalid database name";
    public static final String NON_EXISTING_TABLES_NO_AUTO_CREATE_TEMPLATE =
        "Table auto-creation is disabled, but following tables don't exist: %s, create tables"
            + " manually or enable auto-creation";
    private static final String UNKNOWN_CONNECTION_ERROR_TEMPLATE =
        "Unknown error occurred during connection creation, SQLState: %s, error code: %d";
    private static final String NO_PRIVILEGES_FOR_TABLE_TEMPLATE =
        "User %s doesn't have %s privilege for table %s";
    private static final String NO_PRIVILEGES_FOR_SCHEMA_TEMPLATE =
        "User %s doesn't have %s privilege for schema %s";
    private static final String AUTO_EVOLVE_ENABLED_CAN_NOT_ALTER_TEMPLATE =
        "Auto-evolve is enabled and user is neither a table owner nor a superuser";

    public RedshiftConfigValidation(
        ConfigDef configDef,
        Map<String, String> connectorConfigs,
        ConfigValidator... validators) {
        super(configDef, connectorConfigs, validators);

        try {
            RedshiftSinkConnectorConfig config = new RedshiftSinkConnectorConfig(this.originals());
            this.redshiftDatabaseDialect =
                DatabaseDialects.create(
                    RedshiftDatabaseDialect.class.getSimpleName(),
                    new JdbcSinkConfig(config.getJdbcConfig()));
        } catch (ConfigException ignored) {
        }
    }

    @Override
    protected void performValidation() {
        if (areAnyNotValid(
            "aws.redshift.domain",
            "aws.redshift.port",
            "aws.redshift.database",
            "aws.redshift.user",
            "aws.redshift.password")) {
            return;
        }
        if (!validateResolvable(this) || !validateReachable(this)) {
            return;
        }
        Connection connection;
        try {
            connection = createConnection();
        } catch (SQLException failure) {
            recordConnectionFailure(failure);
            return;
        }
        try (connection) {
            String topics = originals().get("topics");
            if (topics != null && redshiftDatabaseDialect != null) {
                validateTopicsTables(connection, topics);
            }
        } catch (SQLException failure) {
            log.warn("Failed to close connection after validation", LogUtil.redactSensitiveData(failure));
        }
    }

    private void validateTopicsTables(Connection conn, String topics) {
        String tableNameFormat = (String) this.parsedConfig.get("table.name.format");
        String[] topicsTokens = topics.split(",");
        List<String> tableNames = this.tableNames(tableNameFormat, topicsTokens);
        List<String> nonExistingTables = this.nonExistingTables(conn, tableNames);
        if (nonExistingTables.size() > 0) {
            boolean autoCreationEnabled = (Boolean) this.parsedConfig.get("auto.create");
            if (!autoCreationEnabled) {
                this.recordErrors(
                    String.format(
                        NON_EXISTING_TABLES_NO_AUTO_CREATE_TEMPLATE,
                        String.join(",", nonExistingTables)),
                    new String[]{"table.name.format", "auto.create"});
            } else {
                String userName = (String) this.parsedConfig.get("aws.redshift.user");
                String database = (String) this.parsedConfig.get("aws.redshift.database");
                Set<String> schemas = new HashSet<>();
                for (String tableName : nonExistingTables) {
                    String schema = redshiftDatabaseDialect.parseTableIdentifier(tableName).schemaName();
                    schemas.add(schema == null || schema.isEmpty() ? PUBLIC_SCHEMA_NAME : schema);
                }

                for (String schema : schemas) {
                    this.validateUserCanCreateTables(this, conn, userName, schema, database);
                }
            }
        }

        List<String> existingTables = new ArrayList<>(tableNames);
        existingTables.removeAll(nonExistingTables);
        boolean autoEvolveEnabled = (Boolean) this.parsedConfig.get("auto.evolve");
        existingTables.stream()
            .forEach(
                existingTableName ->
                    this.handleExistingTable(
                        this, conn, existingTableName, autoEvolveEnabled));
    }

    void recordConnectionFailure(SQLException failure) {
        SQLException safe = LogUtil.redactSensitiveData(failure);
        log.warn("Redshift connection validation failed", safe);
        if (INVALID_AUTH_SPEC_STATE_CODE.equals(safe.getSQLState())) {
            recordErrors(INVALID_REDSHIFT_CREDENTIALS_MSG, "aws.redshift.user", "aws.redshift.password");
        } else if (DATABASE_DOESNT_EXIST_CODE.equals(safe.getSQLState())) {
            recordError(INVALID_DATABASE_NAME_MSG, "aws.redshift.database");
        } else {
            recordError(
                String.format(UNKNOWN_CONNECTION_ERROR_TEMPLATE, safe.getSQLState(), safe.getErrorCode()),
                "aws.redshift.domain");
        }
    }

    private List<String> tableNames(String tableNameFormat, String[] topicsTokens) {
        return Arrays.stream(topicsTokens)
            .map(m -> tableNameFormat.replace("${topic}", m))
            .collect(Collectors.toList());
    }

    private void handleExistingTable(
        RedshiftConfigValidation result,
        Connection conn,
        String tableName,
        boolean autoEvolveEnabled) {
        String userName = (String) this.parsedConfig.get("aws.redshift.user");
        if (autoEvolveEnabled) {
            boolean isTableOwner = this.isTableOwner(conn, userName, tableName);
            if (!isTableOwner) {
                boolean isSuperUser = this.isSuperUser(conn, userName);
                if (!isSuperUser) {
                    result.recordErrors(
                        AUTO_EVOLVE_ENABLED_CAN_NOT_ALTER_TEMPLATE,
                        new String[]{"aws.redshift.user", "topics"});
                }
            }
        }

        this.validateTablePrivileges(this, conn, userName, tableName, "SELECT");
        this.validateTablePrivileges(this, conn, userName, tableName, "INSERT");
    }

    private boolean isSuperUser(Connection conn, String userName) {
        try (PreparedStatement ps =
            conn.prepareStatement("SELECT usesuper FROM pg_user WHERE usename = ?;")) {
            ps.setString(1, userName);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                Boolean isSuperUser = rs.getBoolean(1);
                return isSuperUser;
            }
        } catch (SQLException failure) {
            log.warn("Failed to check superuser status", LogUtil.redactSensitiveData(failure));
        }

        return false;
    }

    private boolean isTableOwner(Connection conn, String userName, String tableName) {
        try (PreparedStatement ps =
            conn.prepareStatement("SELECT tableowner FROM pg_tables WHERE tablename = ?;")) {
            ps.setString(1, tableName);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                String owner = rs.getString(1);
                return userName.equals(owner);
            }
        } catch (SQLException failure) {
            log.warn("Failed to check table ownership", LogUtil.redactSensitiveData(failure));
        }

        return false;
    }

    private void validateUserCanCreateTables(
        ConfigValidationResult result,
        Connection conn,
        String userName,
        String schemaName,
        String databaseName) {
        this.validateDatabasePrivilege(result, conn, userName, databaseName, "CREATE");
        this.validateSchemaPrivilege(result, conn, userName, schemaName, "CREATE");
        this.validateSchemaPrivilege(result, conn, userName, schemaName, "USAGE");
    }

    private void validateSchemaPrivilege(
        ConfigValidationResult result,
        Connection conn,
        String userName,
        String schemaName,
        String privilegeName) {
        Boolean hasPrivilege =
            this.callPrivilegeProcedure(
                conn, userName, "has_schema_privilege", schemaName, privilegeName);
        if (!hasPrivilege) {
            result.recordError(
                String.format(
                    NO_PRIVILEGES_FOR_SCHEMA_TEMPLATE, userName, privilegeName, schemaName),
                "aws.redshift.user");
        }
    }

    private void validateTablePrivileges(
        RedshiftConfigValidation result,
        Connection conn,
        String userName,
        String tableName,
        String privilegeName) {
        Boolean hasPrivilege =
            this.callPrivilegeProcedure(
                conn, userName, "has_table_privilege", tableName, privilegeName);
        if (!hasPrivilege) {
            result.recordError(
                String.format(
                    NO_PRIVILEGES_FOR_TABLE_TEMPLATE, userName, privilegeName, tableName),
                "topics");
        }
    }

    private void validateDatabasePrivilege(
        ConfigValidationResult result,
        Connection conn,
        String userName,
        String databaseName,
        String privilegeName) {
        Boolean hasPrivilege =
            this.callPrivilegeProcedure(
                conn, userName, "has_database_privilege", databaseName, privilegeName);
        if (!hasPrivilege) {
            result.recordError(
                String.format(
                    "User %s doesn't have %s privilege for database %s",
                    userName, privilegeName, databaseName),
                "aws.redshift.database");
        }
    }

    private boolean callPrivilegeProcedure(
        Connection conn,
        String userName,
        String procedureName,
        String subjectName,
        String privilegeName) {
        try (PreparedStatement ps =
            conn.prepareStatement(String.format("SELECT %s(?, ?, ?);", procedureName))) {
            ps.setString(1, userName);
            ps.setString(2, subjectName);
            ps.setString(3, privilegeName);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return false;
                }
                return rs.getBoolean(1);
            }
        } catch (SQLException failure) {
            log.warn("Failed to check database privileges", LogUtil.redactSensitiveData(failure));
        }

        return false;
    }

    private List<String> nonExistingTables(Connection conn, List<String> tableNames) {
        List<String> result = new ArrayList<>();
        for (String tableName : tableNames) {
            try (Statement statement = conn.createStatement()) {
                statement.executeQuery("SELECT NULL FROM " + tableName + " WHERE 0 = 1");
            } catch (SQLException ignored) {
                result.add(tableName);
            }
        }
        return result;
    }

    private Connection createConnection() throws SQLException {
        String domain = (String) this.parsedConfig.get("aws.redshift.domain");
        Integer port = (Integer) this.parsedConfig.get("aws.redshift.port");
        String database = (String) this.parsedConfig.get("aws.redshift.database");
        String userName = (String) this.parsedConfig.get("aws.redshift.user");
        Password password = (Password) this.parsedConfig.get("aws.redshift.password");
        return DriverManager.getConnection(
            String.format("jdbc:redshift://%s:%s/%s", domain, port, database),
            userName,
            password.value());
    }

    private boolean validateResolvable(ConfigValidationResult result) {
        String domain = (String) this.parsedConfig.get("aws.redshift.domain");

        try {
            InetAddress.getByName(domain);
            return true;
        } catch (UnknownHostException ignored) {
            result.recordError(NOT_RESOLVABLE_MSG, "aws.redshift.domain");
            return false;
        }
    }

    private boolean validateReachable(ConfigValidationResult result) {
        String hostName = (String) this.parsedConfig.get("aws.redshift.domain");
        int portNumber = (Integer) this.parsedConfig.get("aws.redshift.port");

        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(hostName, portNumber), 5000);
            return s.isConnected();
        } catch (Exception ignored) {
            result.recordErrors(
                NOT_REACHABLE_MSG, new String[]{"aws.redshift.domain", "aws.redshift.port"});
            return false;
        }
    }
}

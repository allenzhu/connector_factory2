package io.automq.connect.aws.redshift.jdbc.validation;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialects;
import io.automq.connect.aws.redshift.jdbc.source.JdbcSourceConnectorConfig;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class JdbcSourceConnectorValidation {
    private static final Logger log = LoggerFactory.getLogger(JdbcSourceConnectorValidation.class);
    protected JdbcSourceConnectorConfig config;
    protected Config validationResult;
    private final Map<String, String> connectorConfigs;

    public JdbcSourceConnectorValidation(
        JdbcSourceConnectorConfig config, Config validationResult) {
        this.config = config;
        this.validationResult = validationResult;
        this.connectorConfigs = null;
    }

    public JdbcSourceConnectorValidation(Map<String, String> connectorConfigs) {
        this.connectorConfigs = connectorConfigs;
    }

    public Config validate() {
        try {
            if (this.validationResult == null && this.connectorConfigs != null) {
                Map<String, ConfigValue> configValuesMap =
                    JdbcSourceConnectorConfig.CONFIG_DEF.validateAll(this.connectorConfigs);
                List<ConfigValue> configValues = new ArrayList<>(configValuesMap.values());
                this.validationResult = new Config(configValues);
            }

            boolean hasValidateAllErrors =
                this.validationResult.configValues().stream()
                    .anyMatch(configValue -> !configValue.errorMessages().isEmpty());
            if (hasValidateAllErrors) {
                log.info("Validation failed due to validator errors");
                return this.validationResult;
            }

            if (this.config == null && this.connectorConfigs != null) {
                this.config = new JdbcSourceConnectorConfig(this.connectorConfigs);
            }

            boolean validationResult =
                this.validateMultiConfigs()
                    && this.validateLegacyNewConfigCompatibility()
                    && this.validateQueryConfigs();
            if (validationResult && this.isUsingNewConfigs()) {
                validationResult =
                    this.validateTableInclusionConfigs()
                        && this.validateTsAndIncModeColumnRequirements();
            }

            validationResult = validationResult && this.validatePluginSpecificNeeds();
            if (!validationResult) {
                log.info("Validation failed");
            } else {
                log.info("Validation succeeded");
            }
        } catch (Exception failure) {
            log.error("Error during validation", failure);
        }

        return this.validationResult;
    }

    private boolean validateMultiConfigs() {
        HashMap<String, ConfigValue> configValues = new HashMap<>();
        this.validationResult.configValues().stream()
            .filter(configValue -> configValue.name().equals("transaction.isolation.mode"))
            .forEach(
                configValue -> {
                    configValues.putIfAbsent(configValue.name(), configValue);
                    });
        JdbcSourceConnectorConfig.TransactionIsolationMode transactionIsolationMode =
            JdbcSourceConnectorConfig.TransactionIsolationMode.valueOf(
                this.config.getString("transaction.isolation.mode"));
        if (transactionIsolationMode
            == JdbcSourceConnectorConfig.TransactionIsolationMode.SQL_SERVER_SNAPSHOT) {
            String dialectName = this.config.getString("dialect.name");
            DatabaseDialect dialect;
            if (dialectName != null && !dialectName.trim().isEmpty()) {
                dialect = DatabaseDialects.create(dialectName, this.config);
            } else {
                dialect =
                    DatabaseDialects.findBestFor(
                        this.config.getString("connection.url"), this.config);
            }

            if (!dialect.name()
                .equals(
                    DatabaseDialects.create("SqlServerDatabaseDialect", this.config)
                        .name())) {
                configValues
                    .get("transaction.isolation.mode")
                    .addErrorMessage(
                        "Isolation mode of `"
                            + JdbcSourceConnectorConfig.TransactionIsolationMode
                                .SQL_SERVER_SNAPSHOT
                                .name()
                            + "` can only be configured with a Sql Server Dialect");
                log.warn(
                    "Isolation mode of '{}' can only be configured with a Sql Server Dialect",
                    JdbcSourceConnectorConfig.TransactionIsolationMode.SQL_SERVER_SNAPSHOT
                        .name());
                return false;
            }
        }

        return true;
    }

    private boolean validateLegacyNewConfigCompatibility() {
        boolean usingLegacyConfigs = this.isUsingLegacyConfigs();
        boolean usingNewConfigs = this.isUsingNewConfigs();
        if (this.isUsingQueryConfig()) {
            return true;
        } else if (usingLegacyConfigs && usingNewConfigs) {
            return this.addConfigErrorsForLegacyAndNewConfigConflict();
        } else {
            return !usingLegacyConfigs && !usingNewConfigs
                ? this.addConfigErrorsForNoConfigProvided()
                : true;
        }
    }

    private boolean isUsingLegacyConfigs() {
        Set<String> whitelistSet = this.config.getTableWhitelistSet();
        Set<String> blacklistSet = this.config.getTableBlacklistSet();
        String incrementingColumnName = this.config.getIncrementingColumnName();
        List<String> timestampColumnName = this.config.getTimestampColumnName();
        boolean hasWhitelist = !whitelistSet.isEmpty();
        boolean hasBlacklist = !blacklistSet.isEmpty();
        boolean hasLegacyIncrementing =
            incrementingColumnName != null && !incrementingColumnName.trim().isEmpty();
        boolean hasLegacyTimestamp =
            timestampColumnName != null
                && !timestampColumnName.isEmpty()
                && !timestampColumnName.get(0).trim().isEmpty();
        return hasWhitelist || hasBlacklist || hasLegacyIncrementing || hasLegacyTimestamp;
    }

    private boolean isUsingNewConfigs() {
        Set<String> includeListSet = this.config.getTableIncludeListSet();
        Set<String> excludeListSet = this.config.getTableExcludeListSet();
        List<String> incrementingColumnMapping = this.config.getIncrementingColumnMapping();
        List<String> timestampColumnsMapping = this.config.getTimestampColumnMapping();
        boolean hasIncludeList = !includeListSet.isEmpty();
        boolean hasExcludeList = !excludeListSet.isEmpty();
        boolean hasNewIncrementing =
            incrementingColumnMapping != null && !incrementingColumnMapping.isEmpty();
        boolean hasNewTimestamp =
            timestampColumnsMapping != null && !timestampColumnsMapping.isEmpty();
        return hasIncludeList || hasExcludeList || hasNewIncrementing || hasNewTimestamp;
    }

    private boolean addConfigErrorsForLegacyAndNewConfigConflict() {
        String msg =
            "Cannot mix legacy and new configuration approaches. Legacy configurations"
                + " (table.whitelist, table.blacklist, timestamp.column.name,"
                + " incrementing.column.name) cannot be used together with new configurations"
                + " (table.include.list, table.exclude.list, timestamp.columns.mapping,"
                + " incrementing.column.mapping). Please choose one approach: either use all"
                + " legacy configurations or all new configurations.";
        Set<String> whitelistSet = this.config.getTableWhitelistSet();
        if (!whitelistSet.isEmpty()) {
            this.addConfigError("table.whitelist", msg);
        }

        Set<String> blacklistSet = this.config.getTableBlacklistSet();
        if (!blacklistSet.isEmpty()) {
            this.addConfigError("table.blacklist", msg);
        }

        Set<String> includeListSet = this.config.getTableIncludeListSet();
        if (!includeListSet.isEmpty()) {
            this.addConfigError("table.include.list", msg);
        }

        Set<String> excludeListSet = this.config.getTableExcludeListSet();
        if (!excludeListSet.isEmpty()) {
            this.addConfigError("table.exclude.list", msg);
        }

        List<String> timestampColumnName = this.config.getTimestampColumnName();
        if (timestampColumnName != null
            && !timestampColumnName.isEmpty()
            && !timestampColumnName.get(0).trim().isEmpty()) {
            this.addConfigError("timestamp.column.name", msg);
        }

        List<String> timestampColumnsMapping = this.config.getTimestampColumnMapping();
        if (timestampColumnsMapping != null && !timestampColumnsMapping.isEmpty()) {
            this.addConfigError("timestamp.columns.mapping", msg);
        }

        String incrementingColumnName = this.config.getIncrementingColumnName();
        if (incrementingColumnName != null && !incrementingColumnName.trim().isEmpty()) {
            this.addConfigError("incrementing.column.name", msg);
        }

        List<String> incrementingColumnMapping = this.config.getIncrementingColumnMapping();
        if (incrementingColumnMapping != null && !incrementingColumnMapping.isEmpty()) {
            this.addConfigError("incrementing.column.mapping", msg);
        }

        return false;
    }

    private boolean addConfigErrorsForNoConfigProvided() {
        String msg =
            "At least one table filtering configuration is required. Provide one of:"
                + " table.whitelist, table.blacklist, table.include.list, or"
                + " table.exclude.list.";
        this.addConfigError("table.whitelist", msg);
        this.addConfigError("table.blacklist", msg);
        this.addConfigError("table.include.list", msg);
        this.addConfigError("table.exclude.list", msg);
        return false;
    }

    private boolean validateTableInclusionConfigs() {
        Set<String> includeListSet = this.config.getTableIncludeListSet();
        Set<String> excludeListSet = this.config.getTableExcludeListSet();
        if (!excludeListSet.isEmpty() && includeListSet.isEmpty()) {
            String msg =
                "table.exclude.list cannot be used without table.include.list. Exclude list"
                    + " only applies to tables that match the include list.";
            this.addConfigError("table.exclude.list", msg);
            return false;
        } else {
            return true;
        }
    }

    protected boolean validatePluginSpecificNeeds() {
        return true;
    }

    private boolean validateTsAndIncModeColumnRequirements() {
        return this.validateTsColProvidedWhenRequired()
            && this.validateTsColNotProvidedWhenNotRequired()
            && this.validateIncrColProvidedWhenRequired()
            && this.validateIncrColumnNotProvidedWhenNotRequired();
    }

    private boolean validateTsColProvidedWhenRequired() {
        if (this.config.modeUsesTimestampColumn()) {
            List<String> timestampColumnsMapping = this.config.getTimestampColumnMapping();
            boolean hasNewTimestampConfig =
                timestampColumnsMapping != null && !timestampColumnsMapping.isEmpty();
            if (!hasNewTimestampConfig) {
                String msg =
                    String.format(
                        "Timestamp column configuration must be provided when using mode"
                            + " '%s' or '%s'. Provide 'timestamp.columns.mapping'.",
                        "timestamp", "timestamp+incrementing");
                this.addConfigError("mode", msg);
                log.error(msg);
                return false;
            }
        }

        return true;
    }

    private boolean validateTsColNotProvidedWhenNotRequired() {
        if (!this.config.modeUsesTimestampColumn()) {
            List<String> timestampColumnsMapping = this.config.getTimestampColumnMapping();
            boolean hasNewTimestampConfig =
                timestampColumnsMapping != null && !timestampColumnsMapping.isEmpty();
            if (hasNewTimestampConfig) {
                String msg =
                    String.format(
                        "Timestamp column configurations should not be provided if mode is"
                            + " not '%s' or '%s'. Remove 'timestamp.columns.mapping'.",
                        "timestamp", "timestamp+incrementing");
                this.addConfigError("mode", msg);
                log.error(msg);
                return false;
            }
        }

        return true;
    }

    private boolean validateIncrColProvidedWhenRequired() {
        if (this.config.modeUsesIncrementingColumn()) {
            List<String> incrementingColumnMapping = this.config.getIncrementingColumnMapping();
            boolean hasNewIncrementingConfig =
                incrementingColumnMapping != null && !incrementingColumnMapping.isEmpty();
            if (!hasNewIncrementingConfig) {
                String msg =
                    String.format(
                        "Incrementing column configuration must be provided when using mode"
                            + " '%s' or '%s'. Provide 'incrementing.column.mapping'.",
                        "incrementing", "timestamp+incrementing");
                this.addConfigError("mode", msg);
                log.error(msg);
                return false;
            }
        }

        return true;
    }

    private boolean validateIncrColumnNotProvidedWhenNotRequired() {
        if (!this.config.modeUsesIncrementingColumn()) {
            List<String> incrementingColumnMapping = this.config.getIncrementingColumnMapping();
            boolean hasNewIncrementingConfig =
                incrementingColumnMapping != null && !incrementingColumnMapping.isEmpty();
            if (hasNewIncrementingConfig) {
                String msg =
                    String.format(
                        "Incrementing column configurations should not be provided if mode"
                            + " is not '%s' or '%s'. Remove 'incrementing.column.mapping'.",
                        "incrementing", "timestamp+incrementing");
                this.addConfigError("mode", msg);
                log.error(msg);
                return false;
            }
        }

        return true;
    }

    protected void addConfigError(String configName, String errorMessage) {
        this.validationResult.configValues().stream()
            .filter(cv -> cv.name().equals(configName))
            .findFirst()
            .ifPresent(cv -> cv.addErrorMessage(errorMessage));
    }

    private boolean validateQueryConfigs() {
        if (this.isUsingQueryConfig() && this.isUsingTableFilteringConfigs()) {
            String msg =
                "Do not specify table filtering configs with 'query'. Remove table.whitelist /"
                    + " table.blacklist / table.include.list / table.exclude.list when using"
                    + " query mode, or remove 'query' when using table filtering mode.";
            this.addConfigError("query", msg);
            if (!this.config.getTableWhitelistSet().isEmpty()) {
                this.addConfigError("table.whitelist", msg);
            }

            if (!this.config.getTableBlacklistSet().isEmpty()) {
                this.addConfigError("table.blacklist", msg);
            }

            if (!this.config.getTableIncludeListSet().isEmpty()) {
                this.addConfigError("table.include.list", msg);
            }

            if (!this.config.getTableExcludeListSet().isEmpty()) {
                this.addConfigError("table.exclude.list", msg);
            }

            log.error(msg);
            return false;
        } else {
            return true;
        }
    }

    private boolean isUsingQueryConfig() {
        String query = this.config.getString("query");
        return query != null && !query.isEmpty();
    }

    private boolean isUsingTableFilteringConfigs() {
        return !this.config.getTableWhitelistSet().isEmpty()
            || !this.config.getTableBlacklistSet().isEmpty()
            || !this.config.getTableIncludeListSet().isEmpty()
            || !this.config.getTableExcludeListSet().isEmpty();
    }
}

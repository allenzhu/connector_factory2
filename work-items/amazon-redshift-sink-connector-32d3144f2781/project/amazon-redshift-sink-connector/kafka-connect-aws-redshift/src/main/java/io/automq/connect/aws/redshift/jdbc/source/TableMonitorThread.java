package io.automq.connect.aws.redshift.jdbc.source;

import io.automq.connect.aws.redshift.jdbc.dialect.DatabaseDialect;
import io.automq.connect.aws.redshift.jdbc.util.ConnectionProvider;
import io.automq.connect.aws.redshift.jdbc.util.QuoteMethod;
import io.automq.connect.aws.redshift.jdbc.util.TableCollectionUtils;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class TableMonitorThread extends Thread {
    private static final Logger log = LoggerFactory.getLogger(TableMonitorThread.class);
    private final DatabaseDialect dialect;
    private final ConnectionProvider connectionProvider;
    private final ConnectorContext context;
    private final CountDownLatch shutdownLatch;
    private final long startupMs;
    private final long pollMs;
    private final Set<String> whitelist;
    private final Set<String> blacklist;
    private final Set<String> includeListRegex;
    private final Set<String> excludeListRegex;
    private final boolean useRegexFiltering;
    private final AtomicReference<List<TableId>> tables;
    private final Time time;

    public TableMonitorThread(
        DatabaseDialect dialect,
        ConnectionProvider connectionProvider,
        ConnectorContext context,
        long startupMs,
        long pollMs,
        Set<String> whitelist,
        Set<String> blacklist,
        Time time) {
        this(
            dialect,
            connectionProvider,
            context,
            startupMs,
            pollMs,
            whitelist,
            blacklist,
            null,
            null,
            time);
    }

    public TableMonitorThread(
        DatabaseDialect dialect,
        ConnectionProvider connectionProvider,
        ConnectorContext context,
        long startupMs,
        long pollMs,
        Set<String> whitelist,
        Set<String> blacklist,
        Set<String> includeListRegex,
        Set<String> excludeListRegex,
        Time time) {
        this.dialect = dialect;
        this.connectionProvider = connectionProvider;
        this.context = context;
        this.shutdownLatch = new CountDownLatch(1);
        this.startupMs = startupMs;
        this.pollMs = pollMs;
        this.whitelist = whitelist;
        this.blacklist = blacklist;
        this.includeListRegex = includeListRegex;
        this.excludeListRegex = excludeListRegex;
        this.useRegexFiltering =
            includeListRegex != null && !includeListRegex.isEmpty()
                || excludeListRegex != null && !excludeListRegex.isEmpty();
        this.tables = new AtomicReference<>();
        this.time = time;
    }

    @Override
    public void run() {
        log.info("Starting thread to monitor tables.");

        while (this.shutdownLatch.getCount() > 0L) {
            try {
                log.trace("Starting table update check cycle");
                if (this.updateTables()) {
                    log.trace("Table changes detected, requesting task reconfiguration");
                    this.context.requestTaskReconfiguration();
                } else {
                    log.trace("No table changes detected in this cycle");
                }
            } catch (Exception failure) {
                throw this.fail(failure);
            }

            try {
                log.debug("Waiting {} ms to check for changed tables", this.pollMs);
                boolean shuttingDown = this.shutdownLatch.await(this.pollMs, TimeUnit.MILLISECONDS);
                if (shuttingDown) {
                    log.info("Shutdown signal received, stopping table monitor thread");
                    return;
                }
            } catch (InterruptedException failure) {
                log.error("Unexpected InterruptedException in table monitor thread", failure);
            }
        }
    }

    public List<TableId> tables() {
        log.trace("Requesting current tables list");
        this.awaitTablesReady(this.startupMs);
        List<TableId> tablesSnapshot = this.tables.get();
        if (tablesSnapshot == null) {
            log.info("No Tables snapshot available");
            return null;
        } else {
            Map<String, List<TableId>> duplicates =
                tablesSnapshot.stream()
                    .collect(Collectors.groupingBy(TableId::tableName))
                    .entrySet()
                    .stream()
                    .filter(entry -> entry.getValue().size() > 1)
                    .collect(Collectors.toMap(Entry::getKey, Entry::getValue));
            if (tablesSnapshot.isEmpty()) {
                log.info(
                    "Based on the supplied filtering rules, there are no matching tables to"
                        + " read data.");
            } else {
                log.debug(
                    "Based on the supplied filtering rules, the tables available to read from"
                        + " include: {}",
                    this.dialect
                        .expressionBuilder()
                        .appendList()
                        .delimitedBy(",")
                        .of(tablesSnapshot));
            }

            if (!duplicates.isEmpty()) {
                log.warn("Duplicate table names detected: {}", duplicates);
                String configText;
                if (this.whitelist != null) {
                    configText = "'table.whitelist'";
                } else if (this.blacklist != null) {
                    configText = "'table.blacklist'";
                } else {
                    configText = "'table.whitelist' or 'table.blacklist'";
                }

                String msg =
                    "The connector uses the unqualified table name as the topic name and has"
                        + " detected duplicate unqualified table names. This could lead to"
                        + " mixed data types in the topic and downstream processing errors. To"
                        + " prevent such processing errors, the JDBC Source connector fails to"
                        + " start when it detects duplicate table name configurations. Update"
                        + " the connector's "
                        + configText
                        + " config to include exactly one table in each of the tables"
                        + " listed below.\n"
                        + "\t";
                RuntimeException exception = new ConnectException(msg + duplicates.values());
                throw this.fail(exception);
            } else {
                return tablesSnapshot;
            }
        }
    }

    private void awaitTablesReady(long timeoutMs) {
        try {
            this.time.waitObject(
                this.tables,
                () -> this.tables.get() != null,
                this.time.milliseconds() + timeoutMs);
        } catch (TimeoutException | InterruptedException ignored) {
            log.warn("Timed out or interrupted while awaiting for tables being read.");
        }
    }

    public void shutdown() {
        log.info("Shutting down thread monitoring tables.");
        this.shutdownLatch.countDown();
    }

    private String matchingKey(TableId table, QuoteMethod quoteMethod) {
        return this.dialect
            .expressionBuilder()
            .setValidateIdentifiers(false)
            .append(table, quoteMethod)
            .toString();
    }

    private List<TableId> applyLegacyFiltering(List<TableId> allTables) {
        List<TableId> filteredTables = new ArrayList<>(allTables.size());
        if (this.whitelist != null) {
            log.trace("Applying whitelist filter to tables");

            for (TableId table : allTables) {
                String fqn1 = this.matchingKey(table, QuoteMethod.NEVER);
                String fqn2 = this.matchingKey(table, QuoteMethod.ALWAYS);
                if (this.whitelist.contains(fqn1)
                    || this.whitelist.contains(fqn2)
                    || this.whitelist.contains(table.tableName())) {
                    filteredTables.add(table);
                    log.trace("Table {} passed whitelist filter", table);
                }
            }
        } else if (this.blacklist != null) {
            log.trace("Applying blacklist filter to tables");

            for (TableId tablex : allTables) {
                String fqn1 = this.matchingKey(tablex, QuoteMethod.NEVER);
                String fqn2 = this.matchingKey(tablex, QuoteMethod.ALWAYS);
                if (!this.blacklist.contains(fqn1)
                    && !this.blacklist.contains(fqn2)
                    && !this.blacklist.contains(tablex.tableName())) {
                    filteredTables.add(tablex);
                    log.trace("Table {} passed blacklist filter", tablex);
                }
            }
        } else {
            log.trace("No filters applied, using all tables");
            filteredTables.addAll(allTables);
        }

        return filteredTables;
    }

    private boolean updateTables() {
        List<TableId> allTables;
        try {
            log.info("Fetching all tables from database");
            allTables = this.dialect.tableIds(this.connectionProvider.getConnection());
            log.info("Retrieved {} tables from database: {}", allTables.size(), allTables);
        } catch (SQLException failure) {
            log.error(
                "Error while trying to get updated table list, ignoring and waiting for next"
                    + " table poll interval",
                failure);
            this.connectionProvider.close();
            return false;
        }

        List<TableId> filteredTables;
        if (this.useRegexFiltering) {
            log.debug("Applying regex-based include/exclude filters to tables");
            log.debug("Include regex patterns: {}", this.includeListRegex);
            log.debug("Exclude regex patterns: {}", this.excludeListRegex);
            filteredTables =
                TableCollectionUtils.filterTables(
                    allTables,
                    this.includeListRegex != null
                        ? this.includeListRegex
                        : Collections.emptySet(),
                    this.excludeListRegex != null
                        ? this.excludeListRegex
                        : Collections.emptySet());
            log.info(
                "Regex filtering resulted in {} tables from {} total tables",
                filteredTables.size(),
                allTables.size());
            log.info("Filtered tables: {}", filteredTables);
        } else {
            filteredTables = this.applyLegacyFiltering(allTables);
        }

        List<TableId> priorTablesSnapshot = this.tables.getAndSet(filteredTables);
        if (!Objects.equals(priorTablesSnapshot, filteredTables)) {
            log.info("Filtered tables size: {}", filteredTables);
        }

        synchronized (this.tables) {
            this.tables.notifyAll();
            log.trace("Notified all waiting threads about table updates");
        }

        return !Objects.equals(priorTablesSnapshot, filteredTables);
    }

    private RuntimeException fail(Throwable t) {
        String message =
            "Encountered an unrecoverable error while reading tables from the database";
        log.error(message, t);
        RuntimeException exception = new ConnectException(message, t);
        this.context.raiseError(exception);
        this.shutdownLatch.countDown();
        return exception;
    }
}

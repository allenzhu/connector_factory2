package io.automq.connect.aws.redshift.jdbc.dialect;

import com.google.re2j.Matcher;
import com.google.re2j.Pattern;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.Collectors;

public class DatabaseDialects {
    private static final Pattern PROTOCOL_PATTERN = Pattern.compile("jdbc:([^:]+):(.*)");
    private static final Logger LOG = LoggerFactory.getLogger(DatabaseDialects.class);
    private static final ConcurrentMap<String, DatabaseDialectProvider> REGISTRY =
        new ConcurrentSkipListMap<>();

    private static void loadAllDialects() {
        Iterator<DatabaseDialectProvider> providers =
            ServiceLoader.load(DatabaseDialectProvider.class).iterator();
        try {
            while (providers.hasNext()) {
                try {
                    DatabaseDialectProvider provider = providers.next();
                    REGISTRY.put(provider.getClass().getName(), provider);
                    LOG.debug("Registered dialect provider {}", provider.getClass().getName());
                } catch (ServiceConfigurationError | LinkageError | RuntimeException failure) {
                    LOG.warn("Failed to load a JDBC dialect provider", failure);
                }
            }
        } catch (ServiceConfigurationError | LinkageError | RuntimeException failure) {
            LOG.warn("Failed to enumerate JDBC dialect providers", failure);
        }
        LOG.debug("Registered {} JDBC dialects", REGISTRY.size());
    }

    public static DatabaseDialect findBestFor(String jdbcUrl, AbstractConfig config)
        throws ConnectException {
        DatabaseDialectProvider.JdbcUrlInfo info = extractJdbcUrlInfo(jdbcUrl);
        LOG.debug("Finding best dialect for {}", info.subprotocol());
        int bestScore = 0;
        DatabaseDialectProvider bestMatch = null;

        for (DatabaseDialectProvider provider : REGISTRY.values()) {
            int score = provider.score(info);
            LOG.debug(
                "Dialect {} scored {} against {}",
                new Object[]{provider, score, info.subprotocol()});
            if (score > bestScore) {
                bestMatch = provider;
                bestScore = score;
            }
        }

        if (bestMatch == null) {
            throw new ConnectException("No JDBC dialect provider matched the configured URL");
        }
        LOG.debug(
            "Using dialect {} with score {} against {}",
            new Object[]{bestMatch, bestScore, info.subprotocol()});
        return bestMatch.create(config);
    }

    public static DatabaseDialect create(String dialectName, AbstractConfig config)
        throws ConnectException {
        LOG.debug("Looking for named dialect '{}'", dialectName);
        Set<String> dialectNames = new HashSet<>();

        for (DatabaseDialectProvider provider : REGISTRY.values()) {
            dialectNames.add(provider.dialectName());
            if (provider.dialectName().equals(dialectName)) {
                return provider.create(config);
            }
        }

        for (DatabaseDialectProvider providerx : REGISTRY.values()) {
            if (providerx.dialectName().equalsIgnoreCase(dialectName)) {
                return providerx.create(config);
            }
        }

        throw new ConnectException(
            "Unable to find dialect with name '"
                + dialectName
                + "' in the available dialects: "
                + dialectNames);
    }

    static DatabaseDialectProvider.JdbcUrlInfo extractJdbcUrlInfo(String url) {
        LOG.debug("Validating JDBC URL.");
        Matcher matcher = PROTOCOL_PATTERN.matcher(url);
        if (matcher.matches()) {
            LOG.debug("Validated JDBC URL.");
            return new DatabaseDialects.JdbcUrlDetails(matcher.group(1), matcher.group(2), url);
        } else {
            throw new ConnectException("Invalid JDBC URL");
        }
    }

    public static Collection<DatabaseDialectProvider> registeredDialectProviders() {
        return new HashSet<>(REGISTRY.values());
    }

    public static Collection<String> registeredDialectNames() {
        return REGISTRY.values().stream()
            .map(DatabaseDialectProvider::dialectName)
            .collect(Collectors.toSet());
    }

    private DatabaseDialects() {
    }

    static {
        loadAllDialects();
    }

    static class JdbcUrlDetails implements DatabaseDialectProvider.JdbcUrlInfo {
        final String subprotocol;
        final String subname;
        final String url;

        public JdbcUrlDetails(String subprotocol, String subname, String url) {
            this.subprotocol = subprotocol;
            this.subname = subname;
            this.url = url;
        }

        @Override
        public String subprotocol() {
            return this.subprotocol;
        }

        @Override
        public String subname() {
            return this.subname;
        }

        @Override
        public String url() {
            return this.url;
        }

        @Override
        public String toString() {
            return "JDBC subprotocol '" + this.subprotocol + "'";
        }
    }
}

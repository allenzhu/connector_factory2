package io.automq.connect.aws.redshift.jdbc.dialect;

import org.apache.kafka.common.config.AbstractConfig;

import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

public abstract class DatabaseDialectProvider {
    private final String name;
    public static final int NO_MATCH_SCORE = 0;
    public static final int AVERAGE_MATCHING_SCORE = 10;
    public static final int EXCELLENT_MATCHING_SCORE = 100;

    protected DatabaseDialectProvider(String name) {
        assert name != null;

        this.name = name;
    }

    public abstract int score(DatabaseDialectProvider.JdbcUrlInfo url);

    public abstract DatabaseDialect create(AbstractConfig config);

    public String dialectName() {
        return this.name;
    }

    @Override
    public String toString() {
        return this.dialectName();
    }

    public abstract static class FixedScoreProvider extends DatabaseDialectProvider {
        private final int score;

        protected FixedScoreProvider(String name, int score) {
            super(name);
            this.score = score;
        }

        @Override
        public int score(DatabaseDialectProvider.JdbcUrlInfo jdbcInfo) {
            return this.score;
        }
    }

    public interface JdbcUrlInfo {
        String subprotocol();

        String subname();

        String url();
    }

    public abstract static class SubprotocolBasedProvider extends DatabaseDialectProvider {
        private final Set<String> subprotocols;

        protected SubprotocolBasedProvider(String name, String... subprotocols) {
            this(name, Arrays.asList(subprotocols));
        }

        protected SubprotocolBasedProvider(String name, Collection<String> subprotocols) {
            super(name);
            this.subprotocols = new HashSet<>(subprotocols);
        }

        @Override
        public int score(DatabaseDialectProvider.JdbcUrlInfo urlInfo) {
            if (urlInfo != null) {
                for (String subprotocol : this.subprotocols) {
                    if (subprotocol.equalsIgnoreCase(urlInfo.subprotocol())) {
                        return 100;
                    }
                }

                String combined = urlInfo.subprotocol() + ":" + urlInfo.subname();
                combined = combined.toLowerCase(Locale.getDefault());

                for (String subprotocolx : this.subprotocols) {
                    if (combined.startsWith(subprotocolx.toLowerCase(Locale.getDefault()))) {
                        return 100;
                    }
                }
            }

            return 0;
        }
    }
}

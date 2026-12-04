package io.automq.connect.http;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.Filter;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.filter.AbstractFilter;
import org.apache.logging.log4j.core.filter.CompositeFilter;
import org.apache.logging.log4j.core.filter.Filterable;

import java.util.Set;

public class Log4jLoggingFilter {
    private static boolean filterAlreadyPresent(Filterable appender) {
        Filter existingFilter = appender.getFilter();
        if (existingFilter == null) {
            return false;
        }
        if (existingFilter instanceof DenyAuthorizationLoggingFilter) {
            return true;
        }
        if (existingFilter instanceof CompositeFilter) {
            for (Filter f : ((CompositeFilter) existingFilter).getFiltersArray()) {
                if (!(f instanceof DenyAuthorizationLoggingFilter)) continue;
                return true;
            }
        }
        return false;
    }

    private static synchronized void addLoggingFilter(Filterable appender) {
        if (!Log4jLoggingFilter.filterAlreadyPresent(appender)) {
            DenyAuthorizationLoggingFilter filter = new DenyAuthorizationLoggingFilter();
            filter.start();
            appender.addFilter((Filter) filter);
        }
    }

    public static void addLoggingFilter() {
        LoggerContext context = (LoggerContext) LogManager.getContext((boolean) false);
        Configuration config = context.getConfiguration();
        for (Appender appender : config.getAppenders().values()) {
            if (!(appender instanceof Filterable)) continue;
            Log4jLoggingFilter.addLoggingFilter((Filterable) appender);
        }
    }

    public static class DenyAuthorizationLoggingFilter extends AbstractFilter {
        private static final Set<String> APPLICABLE_LOGGERS =
                Set.of("org.apache.http.wire", "org.apache.http.headers");

        public Filter.Result filter(LogEvent event) {
            if (event != null
                    && APPLICABLE_LOGGERS.contains(event.getLoggerName())
                    && event.getMessage() != null
                    && event.getMessage().getFormattedMessage().contains("Authorization")) {
                return Filter.Result.DENY;
            }
            return Filter.Result.NEUTRAL;
        }
    }
}

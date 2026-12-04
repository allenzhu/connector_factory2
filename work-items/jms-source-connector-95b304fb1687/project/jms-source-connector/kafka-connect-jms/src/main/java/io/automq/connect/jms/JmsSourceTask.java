package io.automq.connect.jms;

import io.automq.connect.jms.core.source.BaseJmsSourceTask;
import io.automq.connect.jms.core.source.JmsSourceRecord;
import io.automq.connect.jms.core.source.RecordConverter;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentMap;

import javax.jms.ConnectionFactory;
import javax.jms.InvalidClientIDException;
import javax.jms.InvalidDestinationException;
import javax.jms.InvalidSelectorException;
import javax.jms.JMSException;
import javax.naming.Context;
import javax.naming.NamingException;

public class JmsSourceTask extends BaseJmsSourceTask<JmsSourceConnectorConfig> {
    static final Logger log = LoggerFactory.getLogger(JmsSourceTask.class);

    protected synchronized ConnectionFactory connectionFactory() {
        Context context = ((JmsSourceConnectorConfig) this.config).initialContext();
        NamingException lookupFailure = null;
        try {
            log.info(
                    "Looking up ConnectionFactory '{}'",
                    (Object) ((JmsSourceConnectorConfig) this.config).connectionFactoryName);
            return (ConnectionFactory)
                    context.lookup(((JmsSourceConnectorConfig) this.config).connectionFactoryName);
        } catch (NamingException e) {
            lookupFailure = e;
            throw new ConnectException(
                    "Exception thrown while looking up '"
                            + ((JmsSourceConnectorConfig) this.config).connectionFactoryName
                            + "'.",
                    (Throwable) e);
        } finally {
            try {
                context.close();
            } catch (NamingException closeException) {
                if (lookupFailure != null) {
                    lookupFailure.addSuppressed(closeException);
                } else {
                    log.warn("Failed to close JNDI context after ConnectionFactory lookup", closeException);
                }
            }
        }
    }

    protected JmsSourceConnectorConfig config(Map<String, String> settings) {
        return new JmsSourceConnectorConfig(settings);
    }

    protected RecordConverter converter() {
        return new GenericRecordConverter(this.config);
    }

    public String version() {
        return Version.getVersion();
    }

    ConcurrentMap<String, JmsSourceRecord> getPendingMessages() {
        return this.pendingMessages;
    }

    boolean isConfigurationError(Throwable t) {
        return t instanceof InvalidDestinationException
                || t instanceof InvalidSelectorException
                || t instanceof InvalidClientIDException;
    }

    protected boolean closeConnectionBeforeRetry(Throwable t) {
        if (this.isConfigurationError(t)) {
            return true;
        }
        return t instanceof JMSException;
    }

    protected boolean isRetriable(Throwable t) {
        if (this.isConfigurationError(t)) {
            return false;
        }
        return t instanceof JMSException;
    }

    long numProduced() {
        return this.numProduced.get();
    }

    boolean isWaitingForPendingToCommit() {
        return this.waitForAllPendingToCommit.get();
    }
}

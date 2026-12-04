package io.automq.connect.jms.core.source;

import io.automq.connect.utils.Strings;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.Session;
import javax.jms.Topic;

public class JmsClientHelper<C extends BaseJmsSourceConnectorConfig> implements Closeable {
    protected static final Logger log = LoggerFactory.getLogger(JmsClientHelper.class);
    private static final boolean TRANSACTION_MODE = false;
    private static final int ACKNOWLEDGE_MODE = 2;
    private final ConnectionFactory connectionFactory;
    protected String clientId;
    protected final C config;
    protected Connection connection;
    private Session session;
    private MessageConsumer messageConsumer;
    private String connectorNameAndTaskId;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    private final AtomicBoolean isActive = new AtomicBoolean(true);
    private final AtomicBoolean isOpen = new AtomicBoolean(false);
    private final Time clock = Time.SYSTEM;

    public JmsClientHelper(
            C config, ConnectionFactory connectionFactory, String connectorTaskAndId) {
        this.config = config;
        this.connectionFactory = connectionFactory;
        this.connectorNameAndTaskId = connectorTaskAndId;
    }

    private Connection createConnection() throws JMSException {
        if (Strings.isNullOrBlank(
                (String) ((BaseJmsConnectorConfig) ((Object) this.config)).username())) {
            log.debug("{} Connecting with no username/password", (Object) this);
            return this.connectionFactory.createConnection();
        }
        log.debug("{} Connecting with username/password", (Object) this);
        return this.connectionFactory.createConnection(
                ((BaseJmsConnectorConfig) ((Object) this.config)).username(),
                ((BaseJmsConnectorConfig) ((Object) this.config)).password());
    }

    public void connect() throws JMSException {
        if (this.isOpen.get() || !this.isActive.get()) {
            return;
        }
        this.lock.writeLock().lock();
        try {
            if (this.isOpen.get() || !this.isActive.get()) {
                return;
            }
            this.connection = this.createConnection();
            this.setClientId();
            log.info("{} Starting connection", (Object) this);
            this.connection.start();
            long startTime = this.clock.milliseconds();
            this.session = this.connection.createSession(false, 2);
            log.info(
                    "{} Created session in {} ms",
                    (Object) this,
                    (Object) (this.clock.milliseconds() - startTime));
            this.messageConsumer = this.createConsumer(this.createDestination());
            log.info("{} Created consumer.", (Object) this);
            this.isOpen.compareAndSet(false, true);
        } catch (Throwable t) {
            log.error("{} could not connect to jms: {}", new Object[]{this, t.getMessage(), t});
            this.close();
            throw t;
        } finally {
            this.lock.writeLock().unlock();
        }
    }

    protected void setClientId() {
        if (((BaseJmsSourceConnectorConfig) ((Object) this.config)).isSubscriptionShared()) {
            return;
        }
        try {
            this.clientId = this.connection.getClientID();
        } catch (JMSException e) {
            log.info("{} Error getting client ID, errorCode={}", this, e.getErrorCode(), e);
        }
        if (Strings.isNotBlank((String) this.clientId)) {
            log.info("{} Found existing JMS client ID '{}'", (Object) this, (Object) this.clientId);
            return;
        }
        this.clientId = this.createClientId();
        try {
            log.info("{} Setting JMS client ID to '{}'", (Object) this, (Object) this.clientId);
            this.connection.setClientID(this.clientId);
        } catch (JMSException e) {
            log.info(
                    "{} Unable to set client ID to '{}', errorCode={}",
                    this,
                    this.clientId,
                    e.getErrorCode(),
                    e);
        }
    }

    private Destination createDestination() throws JMSException {
        switch (((BaseJmsConnectorConfig) ((Object) this.config)).getDestinationType()) {
            case QUEUE:
            {
                return this.session.createQueue(
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .destinationName);
            }
            case TOPIC:
            {
                return this.session.createTopic(
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .destinationName);
            }
        }
        throw new UnsupportedOperationException(
                "Destination type of '"
                        + (Object)
                        ((Object)
                                ((BaseJmsConnectorConfig) ((Object) this.config))
                                        .getDestinationType())
                        + "' is not supported.");
    }

    private MessageConsumer createConsumer(Destination destination) throws JMSException {
        if (((BaseJmsConnectorConfig) ((Object) this.config)).getDestinationType()
                == BaseJmsConnectorConfig.DestinationType.TOPIC) {
            if (!((BaseJmsSourceConnectorConfig) ((Object) this.config)).isSubscriptionDurable()
                    && ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                    .isSubscriptionShared()) {
                return Strings.isNullOrBlank(
                        (String)
                                ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                        .getMessageSelector())
                        ? this.session.createSharedConsumer(
                        (Topic) destination,
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getSubscriptionName())
                        : this.session.createSharedConsumer(
                        (Topic) destination,
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getSubscriptionName(),
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getMessageSelector());
            }
            if (((BaseJmsSourceConnectorConfig) ((Object) this.config)).isSubscriptionDurable()
                    && !((BaseJmsSourceConnectorConfig) ((Object) this.config))
                    .isSubscriptionShared()) {
                return Strings.isNullOrBlank(
                        (String)
                                ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                        .getMessageSelector())
                        ? this.session.createDurableSubscriber(
                        (Topic) destination,
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getSubscriptionName())
                        : this.session.createDurableSubscriber(
                        (Topic) destination,
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getSubscriptionName(),
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getMessageSelector(),
                        false);
            }
            if (((BaseJmsSourceConnectorConfig) ((Object) this.config)).isSubscriptionDurable()
                    && ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                    .isSubscriptionShared()) {
                return Strings.isNullOrBlank(
                        (String)
                                ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                        .getMessageSelector())
                        ? this.session.createSharedDurableConsumer(
                        (Topic) destination,
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getSubscriptionName())
                        : this.session.createSharedDurableConsumer(
                        (Topic) destination,
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getSubscriptionName(),
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getMessageSelector());
            }
        }
        return Strings.isNotBlank(
                (String)
                        ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                                .getMessageSelector())
                ? this.session.createConsumer(
                destination,
                ((BaseJmsSourceConnectorConfig) ((Object) this.config))
                        .getMessageSelector())
                : this.session.createConsumer(destination);
    }

    public Message receive(long timeout) throws JMSException {
        if (this.isHealthy()) {
            this.lock.readLock().lock();
            try {
                Message result = null;
                if (this.isHealthy()) {
                    if (log.isTraceEnabled()) {
                        long startTime = this.clock.milliseconds();
                        result = this.messageConsumer.receive(timeout);
                        if (log.isTraceEnabled()) {
                            if (result == null) {
                                log.trace(
                                        "Received no message from consumer in {} ms",
                                        (Object) (this.clock.milliseconds() - startTime));
                            } else {
                                log.trace(
                                        "Received message with ID='{}' from consumer in {} ms",
                                        (Object) result.getJMSMessageID(),
                                        (Object) (this.clock.milliseconds() - startTime));
                            }
                        }
                    } else {
                        result = this.messageConsumer.receive(timeout);
                    }
                }
                Message message = result;
                return message;
            } finally {
                this.lock.readLock().unlock();
            }
        }
        return null;
    }

    public void acknowledge(Message message) throws JMSException, RetriableException {
        if (this.isHealthy()) {
            this.lock.readLock().lock();
            try {
                if (this.isHealthy()) {
                    if (log.isTraceEnabled()) {
                        long startTime = this.clock.milliseconds();
                        try {
                            message.acknowledge();
                        } finally {
                            if (log.isTraceEnabled()) {
                                log.trace(
                                        "Acknowledge message {} took {} ms",
                                        (Object) message.getJMSMessageID(),
                                        (Object) (this.clock.milliseconds() - startTime));
                            }
                        }
                    } else {
                        message.acknowledge();
                    }
                    return;
                }
                throw new RetriableException("Connection is closed, cannot acknowledge message.");
            } finally {
                this.lock.readLock().unlock();
            }
        }
        throw new RetriableException("Connection is closed, cannot acknowledge message.");
    }

    public boolean isClosed() {
        return !this.isOpen.get();
    }

    private boolean isHealthy() {
        return this.isOpen.get() && this.isActive.get();
    }

    public boolean isDeactivated() {
        return !this.isActive.get();
    }

    public void deactivate() {
        this.lock.writeLock().lock();
        try {
            this.isActive.compareAndSet(true, false);
        } finally {
            this.lock.writeLock().unlock();
        }
    }

    private String createClientId() {
        return ((BaseJmsSourceConnectorConfig) ((Object) this.config)).isSubscriptionDurable()
                || this.config instanceof BaseJmsAsyncSourceConnectorConfig
                && ((BaseJmsAsyncSourceConnectorConfig) ((Object) this.config))
                .isEosConfigured()
                ? this.connectorNameAndTaskId
                : this.connectorNameAndTaskId + UUID.randomUUID().toString().substring(0, 8);
    }

    public String clientId() {
        return this.clientId;
    }

    public String toString() {
        return this.connectorNameAndTaskId;
    }

    @Override
    public void close() {
        this.lock.writeLock().lock();
        try {
            try {
                if (this.messageConsumer != null) {
                    log.debug("Closing message consumer for client {}", (Object) this.clientId);
                    this.messageConsumer.close();
                }
            } catch (JMSException e) {
                log.debug("Closing MessageConsumer threw: ", (Throwable) e);
            } finally {
                this.messageConsumer = null;
            }
            try {
                if (this.session != null) {
                    log.debug("Closing session for client {}", (Object) this.clientId);
                    this.session.close();
                }
            } catch (JMSException e) {
                log.debug("Closing Session threw: ", (Throwable) e);
            } finally {
                this.session = null;
            }
            try {
                if (this.connection != null) {
                    log.debug("Closing connection for client {}", (Object) this.clientId);
                    this.connection.close();
                }
            } catch (JMSException e) {
                log.debug("Closing Connection threw: ", (Throwable) e);
            } finally {
                this.connection = null;
                this.isOpen.set(false);
            }
        } finally {
            this.lock.writeLock().unlock();
        }
    }
}

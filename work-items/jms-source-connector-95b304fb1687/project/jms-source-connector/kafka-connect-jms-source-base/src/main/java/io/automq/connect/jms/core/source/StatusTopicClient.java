package io.automq.connect.jms.core.source;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;

import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Topic;

public class StatusTopicClient implements Closeable {
    private final MessageProducer producer;
    private final MessageConsumer consumer;
    private final JmsSession sharedSession;
    private final JmsSession writerSession;
    private static SequenceState cachedCopy = null;
    private static final long RECEIVE_TIMEOUT_MILLIS = 30000L;
    public static final String SUBSCRIPTION_NAME_PREFIX = "connect-status-topic-";
    private static final Logger log = LoggerFactory.getLogger(StatusTopicClient.class);

    public StatusTopicClient(
            BaseJmsAsyncSourceConnectorConfig config,
            JmsSession sharedSession,
            JmsSession writerSession,
            String statusTopicName)
            throws JMSException {
        String subscriptionName =
                SUBSCRIPTION_NAME_PREFIX + (String) config.originalsStrings().get("name");
        Topic destination = sharedSession.createTopic(statusTopicName);
        this.consumer = sharedSession.createDurableSubscriber(destination, subscriptionName);
        this.producer = writerSession.createProducer((Destination) destination);
        this.sharedSession = sharedSession;
        this.writerSession = writerSession;
    }

    public SequenceState peek() throws JMSException {
        if (cachedCopy != null) {
            log.debug("Entry in local cache {}", (Object) cachedCopy);
            return cachedCopy;
        }
        Message message = this.consumer.receive(30000L);
        if (message == null) {
            return null;
        }
        this.sharedSession.rollback();
        return (SequenceState) message.getBody(SequenceState.class);
    }

    public void write(SequenceState sequenceState) throws JMSException {
        log.trace("Writing {} to state", (Object) sequenceState);
        cachedCopy = sequenceState;
        Message message = this.writerSession.createObjectMessage(sequenceState);
        this.producer.send(message);
        this.writerSession.commit();
    }

    public SequenceState consume(boolean shouldAck) throws JMSException {
        Message m = this.consumer.receive(30000L);
        SequenceState sequenceState = cachedCopy;
        if (m != null) {
            sequenceState = (SequenceState) m.getBody(SequenceState.class);
            log.trace(
                    "Received {} message ids from state, generation id {}",
                    sequenceState != null ? sequenceState.getMessageIds() : "",
                    sequenceState != null ? Long.valueOf(sequenceState.getGenerationId()) : "");
        }
        if (shouldAck) {
            if (m != null) {
                log.debug("Acknowledging messages from state topic");
                m.acknowledge();
            }
            this.acknowledge();
        }
        return sequenceState;
    }

    public void acknowledge() {
        StatusTopicClient.resetCachedCopy();
    }

    private static void resetCachedCopy() {
        cachedCopy = null;
    }

    @Override
    public void close() {
        try {
            if (this.consumer != null) {
                log.info("closing consumer");
                this.consumer.close();
            }
            if (this.producer != null) {
                log.info("closing producer");
                this.producer.close();
            }
        } catch (JMSException e) {
            log.error("Failed to close producer/consumer", (Throwable) e);
        }
    }
}

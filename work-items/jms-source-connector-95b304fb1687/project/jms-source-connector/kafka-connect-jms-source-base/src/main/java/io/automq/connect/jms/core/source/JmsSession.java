package io.automq.connect.jms.core.source;

import io.automq.connect.utils.Strings;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Queue;
import javax.jms.Session;
import javax.jms.Topic;

public class JmsSession {
    private final Session session;
    private static final Logger log = LoggerFactory.getLogger(JmsSession.class);

    public JmsSession(Session session) {
        this.session = session;
    }

    public void acknowledge(Message message) throws JMSException {
        if (this.session.getTransacted()) {
            log.debug("Committing transaction");
            this.session.commit();
        } else {
            log.debug("Acknowledging message");
            message.acknowledge();
        }
    }

    public MessageProducer createProducer(Destination destination) throws JMSException {
        return this.session.createProducer(destination);
    }

    public Queue createQueue(String queueName) throws JMSException {
        return this.session.createQueue(queueName);
    }

    public Topic createTopic(String topicName) throws JMSException {
        return this.session.createTopic(topicName);
    }

    public MessageConsumer createConsumer(
            BaseJmsAsyncSourceConnectorConfig config, Destination destination) throws JMSException {
        if (config.isSubscriptionDurable()
                && config.getDestinationType() == BaseJmsConnectorConfig.DestinationType.TOPIC) {
            return Strings.isNullOrBlank((String) config.getMessageSelector())
                    ? this.session.createDurableSubscriber(
                    (Topic) destination, config.getSubscriptionName())
                    : this.session.createDurableSubscriber(
                    (Topic) destination,
                    config.getSubscriptionName(),
                    config.getMessageSelector(),
                    false);
        }
        return Strings.isNotBlank((String) config.getMessageSelector())
                ? this.session.createConsumer(destination, config.getMessageSelector())
                : this.session.createConsumer(destination);
    }

    public MessageConsumer createDurableSubscriber(Topic topic, String subscriptionName)
            throws JMSException {
        return this.session.createDurableSubscriber(topic, subscriptionName);
    }

    public void rollback() throws JMSException {
        this.session.rollback();
    }

    public void commit() throws JMSException {
        this.session.commit();
    }

    public Message createObjectMessage(Serializable object) throws JMSException {
        return this.session.createObjectMessage(object);
    }

    public void close() throws JMSException {
        this.session.close();
    }
}

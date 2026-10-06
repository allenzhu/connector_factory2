package io.automq.connect.jms.core.source;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.jms.JMSException;
import javax.jms.Message;

public class RecordFactory {
    private final RecordConverter converter;
    private static final Logger log = LoggerFactory.getLogger(RecordFactory.class);

    public RecordFactory(RecordConverter converter) {
        this.converter = converter;
    }

    public JmsSourceRecord newRecord(
            SessionId consumerId, Message message, long generationId, boolean lastMessageInBatch) {
        try {
            return this.converter.record(message, consumerId, generationId, lastMessageInBatch);
        } catch (JMSException e) {
            String messageId;
            try {
                messageId = message.getJMSMessageID();
            } catch (Throwable t) {
                log.debug(
                        "Unable to get message ID from message from {} while reporting conversion"
                                + " failure",
                        (Object) consumerId,
                        (Object) t);
                messageId = "<unknown>";
            }
            throw new ConnectException(
                    String.format(
                            "Failed to create a record for message with id='%s' using %s",
                            messageId, consumerId),
                    (Throwable) e);
        }
    }
}

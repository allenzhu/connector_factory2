package io.automq.connect.jms.core.source;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;

import java.util.Map;
import java.util.UUID;

import javax.jms.JMSException;
import javax.jms.Message;

public class JmsSourceRecord extends SourceRecord {
    public final SessionId sessionId;
    public final Message message;
    public final String messageId;
    public final String internalMessageId;
    public final Long generationId;
    public final boolean lastRecordInTransaction;

    public JmsSourceRecord(
            Map<String, ?> sourcePartition,
            Map<String, ?> sourceOffset,
            String topic,
            Integer partition,
            Schema keySchema,
            Object key,
            Schema valueSchema,
            Object value,
            Message message,
            String messageId,
            SessionId sessionId,
            Long generationId,
            boolean lastRecordInTransaction)
            throws JMSException {
        this(
                sourcePartition,
                sourceOffset,
                topic,
                partition,
                keySchema,
                key,
                valueSchema,
                value,
                message.getJMSTimestamp(),
                null,
                message,
                messageId,
                messageId != null ? messageId : "ID:" + UUID.randomUUID().toString(),
                sessionId,
                generationId,
                lastRecordInTransaction);
    }

    protected JmsSourceRecord(
            Map<String, ?> sourcePartition,
            Map<String, ?> sourceOffset,
            String topic,
            Integer partition,
            Schema keySchema,
            Object key,
            Schema valueSchema,
            Object value,
            Long timestamp,
            Iterable<Header> headers,
            Message message,
            String messageId,
            String internalMessageId,
            SessionId sessionId,
            Long generationId,
            boolean lastRecordInTransaction) {
        super(
                sourcePartition,
                sourceOffset,
                topic,
                partition,
                keySchema,
                key,
                valueSchema,
                value,
                timestamp,
                headers);
        this.sessionId = sessionId;
        this.message = message;
        this.messageId = messageId;
        this.internalMessageId = internalMessageId;
        this.generationId = generationId;
        this.lastRecordInTransaction = lastRecordInTransaction;
    }
}

package io.automq.connect.jms.core.source;

import io.automq.connect.utils.Parameters;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class MessageChannel<SessionT, MessageT, RecordT extends SourceRecord> implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(MessageChannel.class);
    private final BlockingQueue<SessionMessage<SessionT, RecordT, Long>> received;
    private final Adapter<SessionT, MessageT, Long, RecordT> adapter;
    private final MessageCommitment<SessionT, MessageT> messageCommitter;
    private final int maxRecordBatchSize;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public MessageChannel(
            int maxRecordBatchSize,
            int maxPendingMessages,
            Adapter<SessionT, MessageT, Long, RecordT> adapter,
            MessageCommitment<SessionT, MessageT> messageCommitter) {
        Parameters.assertPositive(maxRecordBatchSize, "Maximum record batch size");
        Parameters.assertPositive(maxPendingMessages, "Maximum size of received queue");
        this.adapter = Objects.requireNonNull(adapter);
        this.messageCommitter = Objects.requireNonNull(messageCommitter);
        this.received =
                new LinkedBlockingQueue<SessionMessage<SessionT, RecordT, Long>>(
                        maxPendingMessages);
        this.maxRecordBatchSize = maxRecordBatchSize;
    }

    public boolean isRunning() {
        return this.running.get();
    }

    @Override
    public void close() {
        this.running.set(false);
    }

    public void add(SessionT session, RecordT message, Long generationId)
            throws InterruptedException {
        Objects.requireNonNull(session);
        Objects.requireNonNull(message);
        SessionMessage<SessionT, RecordT, Long> sessionMessage =
                new SessionMessage<>(session, message, generationId);
        this.received.put(sessionMessage);
    }

    public List<RecordT> poll(Duration initialReceiveTimeout, Duration nextReceiveTimeout) {
        List<RecordT> nextBatch = this.computeNextBatch(initialReceiveTimeout, nextReceiveTimeout);
        if (nextBatch == null) {
            return Collections.emptyList();
        }
        return nextBatch;
    }

    protected List<RecordT> computeNextBatch(
            Duration maxReceiveTimeout, Duration nextReceiveTimeout) {
        ArrayList<RecordT> batch = null;
        int batchSize = 0;
        try {
            do {
                if (!this.isRunning()) {
                    log.trace("Returning null batch since channel was closed");
                    return null;
                }
                SessionMessage<SessionT, RecordT, Long> nextMessage =
                        batch == null
                                ? this.received.poll(
                                maxReceiveTimeout.toMillis(), TimeUnit.MILLISECONDS)
                                : this.received.poll(
                                nextReceiveTimeout.toMillis(), TimeUnit.MILLISECONDS);
                if (nextMessage == null) {
                    log.trace(
                            "Returning batch of {} records since no more messages are in the queue",
                            (Object) batchSize);
                    return batch;
                }
                RecordT record = nextMessage.message;
                assert (record != null);
                if (batch == null) {
                    batch = new ArrayList<RecordT>();
                }
                batch.add(record);
            } while (++batchSize < this.maxRecordBatchSize);
            log.trace(
                    "Returning full batch of {} records with {} received and unacknowledged",
                    (Object) batchSize,
                    (Object) this.received.size());
            return batch;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    public int commitMessageInMessageChannel(RecordT record, RecordMetadata metadata) {
        if (record == null) {
            log.trace("Skipping acknowledgement of null record");
            return 0;
        }
        if (!this.isRunning()) {
            log.trace("Skipping acknowledgement of record because channel has been closed");
            return 0;
        }
        MessageT recordMessage = this.adapter.messageFrom(record);
        SessionT recordSession = this.adapter.sessionIdFrom(record);
        Long generationId = this.adapter.generationIdFrom(record);
        return this.messageCommitter.markMessageCommitted(
                recordSession, recordMessage, generationId);
    }

    protected int receivedQueueSize() {
        return this.received.size();
    }

    protected static class SessionMessage<SessionT, MessageT, LongT> {
        private final SessionT session;
        private final MessageT message;
        private final Long generationId;

        public SessionMessage(SessionT session, MessageT message, Long generationId) {
            this.session = session;
            this.message = message;
            this.generationId = generationId;
        }
    }

    @FunctionalInterface
    public static interface MessageCommitment<SessionT, MessageT> {
        public int markMessageCommitted(SessionT var1, MessageT var2, Long var3);
    }

    public static interface Adapter<SessionT, MessageT, IntegerT, RecordT> {
        public RecordT createRecord(SessionT var1, MessageT var2, IntegerT var3, boolean var4);

        public SessionT sessionIdFrom(RecordT var1);

        public MessageT messageFrom(RecordT var1);

        public Long generationIdFrom(RecordT var1);
    }
}

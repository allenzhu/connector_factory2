package io.automq.connect.jms.core.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

class MessageChannelTest {
    @Test
    void blocksProducerUntilBoundedQueueHasCapacity() throws Exception {
        MessageChannel<String, String, SourceRecord> channel =
                new MessageChannel<>(1, 1, new SourceRecordAdapter(), (session, message, id) -> 1);
        SourceRecord first = record("first");
        SourceRecord second = record("second");
        channel.add("session", first, 1L);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> blockedAdd =
                    executor.submit(
                            () -> {
                                channel.add("session", second, 2L);
                                return null;
                            });

            assertThrows(TimeoutException.class, () -> blockedAdd.get(100, TimeUnit.MILLISECONDS));
            assertEquals(
                    List.of(first), channel.poll(Duration.ZERO, Duration.ZERO));
            blockedAdd.get(1, TimeUnit.SECONDS);
            assertEquals(1, channel.receivedQueueSize());
        } finally {
            executor.shutdownNow();
            channel.close();
        }
    }

    private static SourceRecord record(String value) {
        return new SourceRecord(
                Collections.emptyMap(), Collections.emptyMap(), "topic", null, value);
    }

    private static final class SourceRecordAdapter
            implements MessageChannel.Adapter<String, String, Long, SourceRecord> {
        @Override
        public SourceRecord createRecord(
                String session, String message, Long generationId, boolean lastRecordInBatch) {
            return record(message);
        }

        @Override
        public String sessionIdFrom(SourceRecord record) {
            return "session";
        }

        @Override
        public String messageFrom(SourceRecord record) {
            return String.valueOf(record.value());
        }

        @Override
        public Long generationIdFrom(SourceRecord record) {
            return 1L;
        }
    }
}

package io.automq.provider.integration.common.util;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RetryUtilsTest {
    @Test
    void interruptedRetryPreservesCauseAndRestoresInterruptStatus() {
        InterruptedException interruption = new InterruptedException("retry interrupted");

        try {
            InterruptedException thrown =
                assertThrows(
                    InterruptedException.class,
                    () ->
                        RetryUtils.exponentialBackoffRetry(
                            () -> {
                                throw interruption;
                            },
                            1,
                            0,
                            exception -> true));

            assertSame(interruption, thrown);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }
}

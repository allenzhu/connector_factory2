package io.automq.connect.jms.core.source;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class UnacknowledgedMessageTracker {
    private final List<String> messageIds = new ArrayList<String>();
    private CountDownLatch countDownLatch = new CountDownLatch(0);
    private static final Logger log = LoggerFactory.getLogger(UnacknowledgedMessageTracker.class);
    private static final UnacknowledgedMessageTracker tracker = new UnacknowledgedMessageTracker();

    private UnacknowledgedMessageTracker() {
    }

    public static UnacknowledgedMessageTracker getInstance() {
        return tracker;
    }

    public void addAll(List<String> messageId) {
        log.trace("Adding unacked message {} to tracker", messageId);
        this.messageIds.addAll(messageId);
        this.countDownLatch = new CountDownLatch(1);
    }

    public void acknowledgeAll() {
        log.trace("Acknowledging all messages in tracker");
        this.messageIds.clear();
        this.countDownLatch.countDown();
    }

    public void acknowledge(String messageId) {
        log.trace("Acknowledging {} in tracker", (Object) messageId);
        this.messageIds.remove(messageId);
        if (this.messageIds.isEmpty()) {
            this.countDownLatch.countDown();
        }
    }

    public boolean isEmpty() {
        return this.messageIds.isEmpty();
    }

    public boolean awaitEmpty(long timeout, TimeUnit timeUnit) {
        boolean empty = false;
        log.debug(
                "Unacked entries {}, countdown latch count {}",
                this.messageIds,
                (Object) this.countDownLatch.getCount());
        try {
            empty = this.countDownLatch.await(timeout, timeUnit);
        } catch (InterruptedException e) {
            log.warn("Interrupted waiting for message acknowledgement", (Throwable) e);
        }
        return empty;
    }

    public void reset() {
        log.debug("Resetting tracker");
        this.messageIds.clear();
        this.countDownLatch.countDown();
        this.countDownLatch = new CountDownLatch(0);
    }
}

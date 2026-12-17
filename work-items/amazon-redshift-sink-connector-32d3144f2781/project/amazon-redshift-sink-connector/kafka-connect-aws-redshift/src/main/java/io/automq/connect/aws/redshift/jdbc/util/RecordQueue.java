package io.automq.connect.aws.redshift.jdbc.util;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;

public class RecordQueue<RecordT extends SourceRecord> implements RecordDestination<RecordT> {
    private static final Logger log = LoggerFactory.getLogger(RecordQueue.class);
    private final int maxBatchSize;
    private final boolean useLinger;
    private final Duration linger;
    private final Duration maxPollInterruptTime;
    private final BlockingQueue<SourceRecord> queue;
    private final Time clock;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final IntFunction<List<SourceRecord>> batchFactory;
    private final ExecutorService executor;

    public static <T extends SourceRecord> RecordQueue.Builder<T> builder() {
        return new RecordQueue.Builder<>();
    }

    protected RecordQueue(RecordQueue.Builder<RecordT> builder) {
        this.maxBatchSize = builder.maxBatchSize;
        this.linger = builder.linger;
        this.useLinger = !this.linger.isZero() && !this.linger.isNegative();
        this.maxPollInterruptTime = builder.maxPollInterruptTime;
        this.clock = builder.clock;
        this.batchFactory = builder.batchFactory;
        this.queue =
            builder.queue != null
                ? builder.queue
                : builder.queueFactory.apply(builder.maxQueueSize());
        this.executor = builder.executorFactory.get();
    }

    public <T> CompletableFuture<T> submit(
        String operationName,
        String logContext,
        Function<RecordDestination<RecordT>, T> generatorProcessor) {
        log.trace("Submitting {} operation", operationName);
        Objects.requireNonNull(generatorProcessor);
        this.verifyRunning();
        AtomicBoolean stillRun = new AtomicBoolean(true);
        RecordDestination<RecordT> cancellableDestination =
            this.withAdditionalRunningCondition(stillRun::get);
        Supplier<T> supplier =
            this.createLoggingSupplier(
                operationName, logContext, cancellableDestination, generatorProcessor);
        return CompletableFuture.supplyAsync(supplier, this.executor);
    }

    @Override
    public final boolean isRunning() {
        return this.running.get();
    }

    public void send(RecordT record) {
        this.verifyRunning();
        this.queue.add(Objects.requireNonNull(record));
    }

    public boolean send(RecordT record, Duration timeout) throws InterruptedException {
        this.verifyRunning();
        return this.queue.offer(
            Objects.requireNonNull(record), timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void failWith(Throwable failure) {
        this.failure.compareAndSet(null, Objects.requireNonNull(failure));
    }

    protected final boolean hasNoFailure() {
        return this.failure.get() == null;
    }

    public List<SourceRecord> poll() throws InterruptedException {
        List<SourceRecord> records = this.batchFactory.apply(this.maxBatchSize);
        if (!this.isRunning()) {
            log.debug("Returning null batch after shutdown");
            return null;
        } else if (this.failure.get() != null) {
            throw new ConnectException("Error while polling for records", this.failure.get());
        } else {
            int drained = this.queue.drainTo(records, this.maxBatchSize);
            if (drained > 0) {
                log.debug("Returning {} records after draining queue", drained);
                return records;
            } else {
                if (this.useLinger) {
                    int count = drained;
                    long lingerRemainderMs = this.linger.toMillis();
                    long start = this.clock.milliseconds();

                    for (long lingerEndMs = start + lingerRemainderMs;
                        this.isRunning()
                            && this.hasNoFailure()
                            && count < this.maxBatchSize
                            && lingerRemainderMs > 0L;
                        lingerRemainderMs = lingerEndMs - this.clock.milliseconds()) {
                        long maxPollTime =
                            Math.min(this.maxPollInterruptTime.toMillis(), lingerRemainderMs);
                        SourceRecord record = this.queue.poll(maxPollTime, TimeUnit.MILLISECONDS);
                        if (record != null) {
                            records.add(record);
                            count++;
                        }
                    }

                    if (log.isTraceEnabled()) {
                        lingerRemainderMs = Math.max(0L, lingerRemainderMs);
                        log.trace(
                            "Returning {} records after lingering {} ms; {} records waiting in"
                                + " buffer",
                            new Object[]{
                                count,
                                this.linger.toMillis() - lingerRemainderMs,
                                this.queue.size()
                                });
                    }
                } else {
                    log.trace(
                        "Returning 0 records; {} records waiting in buffer", this.queue.size());
                }

                return records;
            }
        }
    }

    public boolean stop() {
        if (!this.running.compareAndSet(true, false)) {
            return false;
        } else {
            this.executor.shutdownNow();
            return true;
        }
    }

    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        return this.executor.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void verifyRunning() {
        if (!this.isRunning()) {
            throw new RecordDestination.DestinationClosedException();
        }
    }

    protected <T> Supplier<T> createLoggingSupplier(
        String operationName,
        String logContext,
        RecordDestination<RecordT> destination,
        Function<RecordDestination<RecordT>, T> generatorProcessor) {
        return () -> {
            Object e;
            try (ConnectLogContext context = new ConnectLogContext(logContext)) {
                try {
                    log.debug("{}Starting {}", context.prefix(), operationName);
                    e = generatorProcessor.apply(destination);
                } catch (Throwable failure) {
                    log.error("{}Exception in RecordQueue thread", context.prefix(), failure);
                    this.failWith(failure);
                    throw failure;
                } finally {
                    log.debug("{}Stopped {}", context.prefix(), operationName);
                }
            }

            return (T) e;
        };
    }

    public static class Builder<RecordT extends SourceRecord> {
        private int maxBatchSize = 1024;
        private int maxQueueSize = 0;
        private Duration linger = Duration.ZERO;
        private Duration maxPollInterruptTime = Duration.ofSeconds(1L);
        private Time clock = Time.SYSTEM;
        private BlockingQueue<SourceRecord> queue;
        private IntFunction<List<SourceRecord>> batchFactory = ArrayList::new;
        private IntFunction<BlockingQueue<SourceRecord>> queueFactory = ArrayBlockingQueue::new;
        private Supplier<ExecutorService> executorFactory = Executors::newCachedThreadPool;

        public RecordQueue.Builder<RecordT> maxBatchSize(int maxBatchSize) {
            if (maxBatchSize < 1) {
                throw new IllegalArgumentException("Maximum batch size must be positive");
            } else {
                this.maxBatchSize = maxBatchSize;
                return this;
            }
        }

        public int maxBatchSize() {
            return this.maxBatchSize;
        }

        public RecordQueue.Builder<RecordT> maxQueueSize(int maxQueueSize) {
            if (maxQueueSize < 1) {
                throw new IllegalArgumentException("Maximum queue size must be positive");
            } else {
                this.maxQueueSize = maxQueueSize;
                return this;
            }
        }

        public int maxQueueSize() {
            return this.maxQueueSize < 1 ? this.maxBatchSize() * 2 : this.maxQueueSize;
        }

        public RecordQueue.Builder<RecordT> maxPollLinger(Duration duration) {
            this.linger = Objects.requireNonNull(duration);
            return this;
        }

        public RecordQueue.Builder<RecordT> maxPollInterruptTime(Duration duration) {
            this.maxPollInterruptTime = Objects.requireNonNull(duration);
            return this;
        }

        public RecordQueue.Builder<RecordT> clock(Time clock) {
            this.clock = Objects.requireNonNull(clock);
            return this;
        }

        public RecordQueue.Builder<RecordT> batchFactory(
            IntFunction<List<SourceRecord>> batchFactory) {
            this.batchFactory = Objects.requireNonNull(batchFactory);
            return this;
        }

        public RecordQueue.Builder<RecordT> queueFactory(
            IntFunction<BlockingQueue<SourceRecord>> queueFactory) {
            this.queueFactory = Objects.requireNonNull(queueFactory);
            return this;
        }

        public RecordQueue.Builder<RecordT> executorFactory(
            Supplier<ExecutorService> executorFactory) {
            this.executorFactory = Objects.requireNonNull(executorFactory);
            return this;
        }

        public RecordQueue.Builder<RecordT> maxExecutorThreads(int maxThreads) {
            return this.executorFactory(
                () -> {
                    ThreadPoolExecutor executor =
                        new ThreadPoolExecutor(
                            maxThreads,
                            maxThreads,
                            60L,
                            TimeUnit.SECONDS,
                            new LinkedBlockingQueue<>());
                    executor.allowCoreThreadTimeOut(true);
                    executor.prestartCoreThread();
                    return executor;
                    });
        }

        public RecordQueue.Builder<RecordT> queue(BlockingQueue<SourceRecord> queue) {
            this.queue = queue;
            return this;
        }

        public RecordQueue<RecordT> build() {
            return new RecordQueue<>(this);
        }
    }
}

package io.automq.connect.operations;

import io.automq.connect.utils.collect.Destination;

import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Comparator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class OperationExecutor<OperationT extends Operation<? extends OperationContext<?>>> {
    private static final Logger log = LoggerFactory.getLogger(OperationExecutor.class);
    private final Time clock;
    private final Map<Map<String, ?>, Map<String, ?>> offsetsByEntityName = new ConcurrentHashMap();
    private final PriorityQueue<OperationT> operationQueue;
    private final BlockingQueue<OperationFuture<OperationT>> executingOperations;
    private final BlockingQueue<SourceRecord> recordQueue;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final int maxBatchSize;
    private final Duration maxPollInterval;
    private final Duration requestInterval;
    private final Destination<SourceRecord> destination = new ExecutorDestination();
    private final OperationExecutorListener<OperationT> listener;
    private final OffsetStorageReader offsetStorageReader;

    public static <OperationT extends Operation<? extends OperationContext<?>>>
            Builder<OperationT> create() {
        return new Builder<OperationT>();
    }

    protected OperationExecutor(Builder<OperationT> builder) {
        this.maxBatchSize = builder.maxBatchSize;
        this.maxPollInterval = builder.maxPollInterval;
        this.requestInterval = builder.requestInterval;
        this.recordQueue = new LinkedBlockingQueue<SourceRecord>(this.maxBatchSize * 2);
        this.executingOperations =
                new LinkedBlockingQueue<OperationFuture<OperationT>>(builder.maxInFlightOperations);
        Comparator<Operation<?>> priorityFunction =
                builder.priorityFunction != null
                        ? builder.priorityFunction
                        : OperationOrder.earliestOperation();
        this.operationQueue = new PriorityQueue<OperationT>(priorityFunction);
        this.listener =
                builder.listener != null
                        ? builder.listener
                        : new OperationExecutorListener<OperationT>() {};
        this.clock = builder.clock != null ? builder.clock : Time.SYSTEM;
        this.offsetStorageReader = builder.offsetStorageReader;
        assert (this.clock != null);
        assert (this.listener != null);
        assert (this.maxBatchSize > 0);
        assert (this.maxPollInterval != null);
        assert (this.maxPollInterval.toMillis() >= 0L);
    }

    public boolean isRunning() {
        return this.running.get();
    }

    public synchronized void submitOperation(OperationT operation) {
        if (operation == null) {
            return;
        }
        if (!this.isRunning()) {
            log.trace("Executor is not running; dropping operation {}", operation);
            return;
        }
        this.listener.operationSubmitted(operation);
        this.enqueueOperation(operation);
        this.startNextOperations();
    }

    protected void enqueueOperation(OperationT operation) {
        assert (operation != null);
        if (this.isEnqueued(operation)) {
            throw new IllegalStateException("The operation " + operation + "is already enqueued");
        }
        if (this.isExecuting(operation)) {
            throw new IllegalStateException("The operation " + operation + "is already executing");
        }
        log.debug("Submit:   {} after delay of {}ms", operation, operation.delayMillis());
        this.operationQueue.add(operation);
        this.listener.operationEnqueued(operation);
    }

    public List<SourceRecord> pollForRecords() throws InterruptedException {
        return this.pollForRecords(this.maxPollInterval);
    }

    public synchronized List<SourceRecord> pollForRecords(Duration maxWaitTime)
            throws InterruptedException {
        if (!this.isRunning()) {
            return null;
        }
        this.removeAllCompletedOperations();
        this.startNextOperations();
        LinkedList<SourceRecord> results = new LinkedList<SourceRecord>();
        this.recordQueue.drainTo(results, this.maxBatchSize);
        if (maxWaitTime != null && results.size() < this.maxBatchSize) {
            long stopTime = this.clock.milliseconds() + maxWaitTime.toMillis();
            long remainingMillis = stopTime - this.clock.milliseconds();
            while (remainingMillis > 0L && results.size() < this.maxBatchSize) {
                SourceRecord record = this.recordQueue.poll(remainingMillis, TimeUnit.MILLISECONDS);
                if (record != null) {
                    results.add(record);
                }
                remainingMillis = stopTime - this.clock.milliseconds();
            }
        }
        int recordCount = results.size();
        this.listener.recordsReturned(recordCount);
        log.trace("Drain:    {} records", (Object) recordCount);
        return results;
    }

    public synchronized void stop() {
        log.debug("Stopping the operation executor");
        this.running.set(false);
        this.listener.executorStopping();
        log.trace("Clearing the queue of submitted by not-yet-executed operations");
        this.operationQueue.clear();
        while (!this.executingOperations.isEmpty()) {
            OperationFuture<OperationT> future = this.executingOperations.poll();
            if (future == null || future.isDone()) continue;
            log.debug("Cancel:    {}", future.operation());
            if (!future.cancel(true)) {
                log.debug("Unable to cancel {}", future.operation());
            }
            this.listener.operationCancelled(future.operation());
        }
        this.listener.executorStopped();
    }

    public Destination<SourceRecord> destination() {
        return this.destination;
    }

    protected void afterEnqueuing(SourceRecord record) {
        this.offsetsByEntityName.put(record.sourcePartition(), record.sourceOffset());
        this.listener.recordSent(record);
    }

    boolean isEnqueued(OperationT operation) {
        return this.operationQueue.contains(operation);
    }

    boolean isExecuting(OperationT operation) {
        for (OperationFuture<OperationT> operationFuture : this.executingOperations) {
            if (operationFuture.operation() != operation) continue;
            return true;
        }
        return false;
    }

    boolean isNotEnqueuedOrExecuting(OperationT operation) {
        return !this.isEnqueued(operation) && !this.isExecuting(operation);
    }

    protected void startNextOperations() {
        while (this.isRunning()
                && !this.operationQueue.isEmpty()
                && this.canExecuteAnotherOperation()) {
            OperationT nextOperation = this.operationQueue.peek();
            long delayMillis = nextOperation.startMillis() - this.clock.milliseconds();
            if (delayMillis <= 0L) {
                this.startOperation(this.operationQueue.poll());
                continue;
            }
            log.trace(
                    "Skip:     {} will be run next in {}ms, plus {} more operation(s) in the queue",
                    new Object[] {nextOperation, delayMillis, this.operationQueue.size() - 1});
            break;
        }
    }

    protected void startOperation(OperationT operation) {
        log.debug("Begin:    {}", operation);
        Future<Integer> future = operation.start();
        this.executingOperations.add(new OperationFuture<OperationT>(operation, future));
        this.listener.operationStarted(operation);
    }

    protected void removeAllCompletedOperations() throws InterruptedException {
        OperationFuture<OperationT> firstIncomplete = null;
        while (!this.executingOperations.isEmpty()) {
            OperationFuture<OperationT> executingOperation = this.executingOperations.peek();
            if (executingOperation == null) continue;
            if (firstIncomplete != null && firstIncomplete == executingOperation) break;
            if (!executingOperation.isDone()) {
                log.trace("Running:  {}", executingOperation.operation());
                this.executingOperations.put(this.executingOperations.poll());
                if (firstIncomplete != null) continue;
                firstIncomplete = executingOperation;
                continue;
            }
            executingOperation = this.executingOperations.poll();
            if (firstIncomplete == executingOperation) {
                firstIncomplete = null;
            }
            if (executingOperation.isCancelled()) {
                log.trace("Cancelled: {}", executingOperation.operation());
                this.listener.operationCancelled(executingOperation.operation());
                continue;
            }
            OperationT completedOperation = executingOperation.operation();
            OperationStatus status = completedOperation.status();
            if (status.isFailed()) {
                Exception failure = status.failureError();
                this.listener.operationFailed(executingOperation.operation(), failure);
                if (status.isRetriable()) {
                    log.trace("Retrying: {}", completedOperation);
                    completedOperation.resetForRetry();
                    this.enqueueOperation(completedOperation);
                    continue;
                }
                throw new ConnectException(
                        String.format(
                                "Failed: %s, reason=%s", completedOperation, failure.getMessage()),
                        (Throwable) failure);
            }
            try {
                Integer numRecords = executingOperation.get();
                this.listener.operationSucceeded(executingOperation.operation(), numRecords);
                log.debug(
                        "Finish:   {}, enqueued {} records",
                        completedOperation,
                        (Object) numRecords);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                throw new ConnectException(
                        String.format(
                                "Error executing %s: %s", completedOperation, cause.getMessage()),
                        cause);
            }
            Map<String, ?> entityOffset =
                    this.offsetsByEntityName.get(completedOperation.partition());
            if (entityOffset == null && this.offsetStorageReader != null) {
                entityOffset = this.offsetStorageReader.offset(completedOperation.partition());
            }
            completedOperation.nextOperations(entityOffset).stream()
                    .filter(Objects::nonNull)
                    .forEach(
                            nextOperation -> {
                                log.trace("Next:     {}", nextOperation);
                                if (this.requestInterval != null) {
                                    nextOperation.setDelay(this.requestInterval);
                                }
                                this.enqueueNextOperation(nextOperation);
                            });
        }
    }

    @SuppressWarnings("unchecked")
    private void enqueueNextOperation(Operation<?> operation) {
        this.enqueueOperation((OperationT) operation);
    }

    protected boolean canExecuteAnotherOperation() {
        return this.executingOperations.remainingCapacity() > 0;
    }

    protected class ExecutorDestination implements Destination<SourceRecord> {
        protected ExecutorDestination() {}

        public void send(SourceRecord record) throws InterruptedException {
            if (record == null || !OperationExecutor.this.isRunning()) {
                return;
            }
            int retryCount = 0;
            while (OperationExecutor.this.isRunning()) {
                if (OperationExecutor.this.recordQueue.offer(record, 5L, TimeUnit.SECONDS)) {
                    OperationExecutor.this.afterEnqueuing(record);
                    return;
                }
                log.trace(
                        "Could not append record to recordQueue, retry-count {}",
                        (Object) (++retryCount));
            }
        }

        public boolean send(SourceRecord record, long timeout, TimeUnit unit)
                throws InterruptedException {
            if (record == null) {
                return false;
            }
            if (!OperationExecutor.this.recordQueue.offer(record, timeout, unit)) {
                return false;
            }
            OperationExecutor.this.afterEnqueuing(record);
            return true;
        }
    }

    public static class Builder<OperationT extends Operation<? extends OperationContext<?>>> {
        protected int maxBatchSize = 100;
        protected int maxInFlightOperations = 10;
        protected Duration maxPollInterval = Duration.ofMillis(100L);
        protected Duration requestInterval;
        protected OperationExecutorListener<OperationT> listener;
        protected Time clock;
        protected Comparator<Operation<?>> priorityFunction;
        protected OffsetStorageReader offsetStorageReader;

        public Builder<OperationT> withMaxBatchSize(int maxBatchSize) {
            if (maxBatchSize < 1) {
                throw new IllegalArgumentException("Batch size must be at least one");
            }
            this.maxBatchSize = maxBatchSize;
            return this;
        }

        public Builder<OperationT> withMaxInFlightOperations(int maxInFlightOperations) {
            if (maxInFlightOperations < 1) {
                throw new IllegalArgumentException("Must allow at least one in-flight operation");
            }
            this.maxInFlightOperations = maxInFlightOperations;
            return this;
        }

        public Builder<OperationT> withMaxPollInterval(Duration maxPollInterval) {
            if (maxPollInterval == null) {
                throw new IllegalArgumentException("Must specify a maximum poll duration");
            }
            if (maxPollInterval.toMillis() < 0L) {
                throw new IllegalArgumentException("The maximum poll duration may not be negative");
            }
            this.maxPollInterval = maxPollInterval;
            return this;
        }

        public Builder<OperationT> withRequestInterval(Duration requestInterval) {
            if (requestInterval != null) {
                if (requestInterval.toMillis() < 0L) {
                    throw new IllegalArgumentException(
                            "Request interval duration may not be negative");
                }
                this.requestInterval = requestInterval;
            }
            return this;
        }

        public Builder<OperationT> withListener(OperationExecutorListener<OperationT> listener) {
            this.listener = listener;
            return this;
        }

        public Builder<OperationT> withPriorityFunction(Comparator<Operation<?>> priorityFunction) {
            this.priorityFunction = priorityFunction;
            return this;
        }

        public Builder<OperationT> withClock(Time clock) {
            this.clock = clock;
            return this;
        }

        public Builder<OperationT> withOffsetStorageReader(
                OffsetStorageReader offsetStorageReader) {
            this.offsetStorageReader = offsetStorageReader;
            return this;
        }

        public OperationExecutor<OperationT> build() {
            return new OperationExecutor<OperationT>(this);
        }
    }
}

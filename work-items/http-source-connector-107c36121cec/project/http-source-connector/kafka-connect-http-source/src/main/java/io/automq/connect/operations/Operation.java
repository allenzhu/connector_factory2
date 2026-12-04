package io.automq.connect.operations;

import io.automq.connect.utils.collect.ImmutableMap;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Future;

public abstract class Operation<ContextT extends OperationContext> {
    protected final ContextT context;
    protected final String name;
    private final Map<String, ?> offset;
    private Duration delay;
    private long startTimeMillis;
    private OperationResult<ContextT> result;
    private OperationPriority priority = OperationPriority.NORMAL;

    public Operation(ContextT context, String name, Map<String, ?> offset) {
        this.context = Objects.requireNonNull(context);
        this.name = Objects.requireNonNull(name);
        this.offset = offset != null ? ImmutableMap.copyOf(offset) : Collections.emptyMap();
        this.result = this.createResult(this.context);
        this.startTimeMillis = context.clock().milliseconds();
    }

    protected OperationResult<ContextT> createResult(ContextT context) {
        return new OperationResult<ContextT>(context, this.originalOffset(), null);
    }

    public OperationPriority priority() {
        return this.priority;
    }

    public Operation<ContextT> setPriority(OperationPriority priority) {
        this.priority = Objects.requireNonNull(priority);
        return this;
    }

    public Operation<ContextT> setDelay(Duration delay) {
        this.delay = delay != null && delay.toMillis() > 0L ? delay : Duration.ZERO;
        this.startTimeMillis = this.context.clock().milliseconds() + this.delay.toMillis();
        return this;
    }

    public long startMillis() {
        return this.startTimeMillis;
    }

    public Duration delayMillis() {
        return this.delay;
    }

    public String name() {
        return this.name;
    }

    public abstract String description();

    protected Map<String, ?> originalOffset() {
        return this.offset;
    }

    public final Future<Integer> start() {
        this.result().start();
        return this.doStart();
    }

    protected abstract Future<Integer> doStart();

    protected final Map<String, ?> partition() {
        return this.context.partition();
    }

    public OperationStatus status() {
        return this.result;
    }

    protected OperationResult<ContextT> result() {
        return this.result;
    }

    protected void resetForRetry() {
        OperationStatus status = this.status();
        if (status.isRetriable()) {
            this.setDelay(status.retryDelay());
        }
        this.result = this.createResult(this.context);
    }

    public List<? extends Operation<ContextT>> nextOperations(Map<String, ?> offsets) {
        if (this.status().isCancelled()) {
            return null;
        }
        if (this.status().isRetriable()) {
            return Collections.singletonList(this);
        }
        ArrayList<Operation<ContextT>> result = new ArrayList<Operation<ContextT>>();
        this.createNextOperations(offsets, result);
        return result;
    }

    protected void createNextOperations(
            Map<String, ?> offsets, List<Operation<ContextT>> operations) {}

    public String toString() {
        return this.description();
    }
}

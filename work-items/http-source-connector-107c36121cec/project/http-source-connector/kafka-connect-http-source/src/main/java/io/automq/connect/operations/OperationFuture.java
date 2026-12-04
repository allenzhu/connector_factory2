package io.automq.connect.operations;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

class OperationFuture<OperationT extends Operation<? extends OperationContext<?>>> implements Future<Integer> {
    private final OperationT operation;
    private final Future<Integer> future;

    public OperationFuture(OperationT operation, Future<Integer> future) {
        this.operation = operation;
        this.future = future;
    }

    public OperationT operation() {
        return this.operation;
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
        return this.future.cancel(mayInterruptIfRunning);
    }

    @Override
    public boolean isCancelled() {
        return this.future.isCancelled();
    }

    @Override
    public boolean isDone() {
        return this.future.isDone();
    }

    @Override
    public Integer get() throws InterruptedException, ExecutionException {
        return this.future.get();
    }

    @Override
    public Integer get(long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        return this.future.get(timeout, unit);
    }

    public String toString() {
        return String.format("OperationFuture(done=%s, op=%s)", this.isDone(), this.operation);
    }
}

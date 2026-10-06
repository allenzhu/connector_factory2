package io.automq.connect.operations;

import java.time.Duration;
import java.util.Comparator;
import java.util.Objects;

public class OperationOrder {
    public static Comparator<Operation<?>> earliestOperation() {
        return (o1, o2) -> (int) (o1.startMillis() - o2.startMillis());
    }

    public static Comparator<Operation<?>> highestPriority() {
        return OperationOrder::highestPriorityFirst;
    }

    public static Comparator<Operation<?>> highestPriority(Duration maxStartTimeVariance) {
        long maxTimeVarianceMillis = Objects.requireNonNull(maxStartTimeVariance).toMillis();
        if (maxTimeVarianceMillis < 0L) {
            throw new IllegalArgumentException(
                    "The maximum start time variance may not be negative");
        }
        if (maxTimeVarianceMillis == 0L) {
            return OperationOrder.highestPriority();
        }
        return (o1, o2) -> {
            long timeDelta = o1.startMillis() - o2.startMillis();
            if (Math.abs(timeDelta) > maxTimeVarianceMillis) {
                return (int) timeDelta;
            }
            return OperationOrder.highestPriorityFirst(o1, o2);
        };
    }

    protected static int highestPriorityFirst(Operation<?> o1, Operation<?> o2) {
        return o2.priority().value() - o1.priority().value();
    }
}

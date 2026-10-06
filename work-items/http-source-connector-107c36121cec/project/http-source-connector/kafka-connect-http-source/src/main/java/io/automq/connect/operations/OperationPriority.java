package io.automq.connect.operations;

public final class OperationPriority implements Comparable<OperationPriority> {
    public static final int MINIMUM_PRIORITY_VALUE = 0;
    public static final int MAXIMUM_PRIORITY_VALUE = 10;
    public static final OperationPriority MINIMUM = new OperationPriority(0);
    public static final OperationPriority NORMAL = new OperationPriority(5);
    public static final OperationPriority MAXIMUM = new OperationPriority(10);
    private final int priority;

    public static OperationPriority of(short priority) {
        if (priority == MINIMUM.value()) {
            return MINIMUM;
        }
        if (priority == NORMAL.value()) {
            return NORMAL;
        }
        if (priority == MAXIMUM.value()) {
            return MAXIMUM;
        }
        if (priority < 0) {
            throw new IllegalArgumentException("The priority may not be less than 0");
        }
        if (priority > 10) {
            throw new IllegalArgumentException("The priority may not be greater than 10");
        }
        return new OperationPriority(priority);
    }

    private OperationPriority(int priority) {
        this.priority = priority;
    }

    public int value() {
        return this.priority;
    }

    public boolean isHigherThan(OperationPriority other) {
        return this.value() > other.value();
    }

    public boolean isLowerThan(OperationPriority other) {
        return this.value() < other.value();
    }

    public int hashCode() {
        return this.priority;
    }

    public boolean equals(Object obj) {
        if (obj == this) {
            return true;
        }
        if (obj instanceof OperationPriority) {
            OperationPriority that = (OperationPriority) obj;
            return this.priority == that.priority;
        }
        return false;
    }

    public String toString() {
        return "OperationPriority(" + this.priority + ")";
    }

    @Override
    public int compareTo(OperationPriority other) {
        return this.priority - other.priority;
    }
}

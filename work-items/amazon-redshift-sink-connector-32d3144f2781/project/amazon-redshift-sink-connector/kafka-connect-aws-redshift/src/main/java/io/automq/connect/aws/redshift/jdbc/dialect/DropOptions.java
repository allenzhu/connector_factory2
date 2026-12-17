package io.automq.connect.aws.redshift.jdbc.dialect;

import java.util.Objects;

public class DropOptions {
    private final boolean ifExists;
    private final boolean cascade;

    public DropOptions() {
        this(false, false);
    }

    protected DropOptions(boolean ifExists, boolean cascade) {
        this.ifExists = ifExists;
        this.cascade = cascade;
    }

    public boolean ifExists() {
        return this.ifExists;
    }

    public boolean cascade() {
        return this.cascade;
    }

    public DropOptions setIfExists(boolean ifExists) {
        return new DropOptions(ifExists, this.cascade);
    }

    public DropOptions setCascade(boolean cascade) {
        return new DropOptions(this.ifExists, cascade);
    }

    @Override
    public String toString() {
        return "DropOptions{ifExists=" + this.ifExists + ", cascade=" + this.cascade + "}";
    }

    @Override
    public int hashCode() {
        return Objects.hash(this.ifExists, this.cascade);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) {
            return true;
        } else if (!(obj instanceof DropOptions)) {
            return false;
        } else {
            DropOptions that = (DropOptions) obj;
            return this.ifExists() == that.ifExists() && this.cascade() == that.cascade();
        }
    }
}

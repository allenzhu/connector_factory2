package io.automq.connect.jms.core.source;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;

public class SequenceState implements Serializable {
    private long generationId;
    private List<String> messageIds;

    public SequenceState(long generationId, List<String> messageIds) {
        this.generationId = generationId;
        this.messageIds = messageIds;
    }

    public long getGenerationId() {
        return this.generationId;
    }

    public List<String> getMessageIds() {
        return this.messageIds;
    }

    public String toString() {
        return "SequenceState{generationId="
                + this.generationId
                + ", messageIds="
                + this.messageIds
                + '}';
    }

    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || this.getClass() != o.getClass()) {
            return false;
        }
        SequenceState that = (SequenceState) o;
        return this.generationId == that.generationId
                && Objects.equals(this.messageIds, that.messageIds);
    }

    public int hashCode() {
        return Objects.hash(this.generationId, this.messageIds);
    }
}

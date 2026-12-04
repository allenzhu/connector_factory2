package io.automq.connect.jms.core.source;

import java.util.Objects;

public class SessionId {
    protected final ConnectionId connectionId;
    protected final int id;
    protected final int hc;
    protected final String str;

    public SessionId(ConnectionId connectionId, int sessionId) {
        this.connectionId = Objects.requireNonNull(connectionId);
        this.id = sessionId;
        this.hc = Objects.hash(connectionId, sessionId);
        this.str = String.format("connection %s session %d", connectionId.id, sessionId);
    }

    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || this.getClass() != o.getClass()) {
            return false;
        }
        SessionId that = (SessionId) o;
        return Objects.equals(this.connectionId, that.connectionId) && this.id == that.id;
    }

    public int hashCode() {
        return this.hc;
    }

    public String toString() {
        return this.str;
    }

    public ConnectionId getConnectionId() {
        return this.connectionId;
    }
}

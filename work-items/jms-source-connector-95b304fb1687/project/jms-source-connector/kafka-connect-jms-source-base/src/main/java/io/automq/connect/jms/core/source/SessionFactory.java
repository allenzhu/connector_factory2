package io.automq.connect.jms.core.source;

import javax.jms.Connection;
import javax.jms.JMSException;

public class SessionFactory {
    private BaseJmsAsyncSourceConnectorConfig config;

    public SessionFactory(BaseJmsAsyncSourceConnectorConfig config) {
        this.config = config;
    }

    public JmsSession createSession(Connection connection) throws JMSException {
        if (this.config.isEosConfigured()) {
            return new JmsSession(connection.createSession(true, 0));
        }
        return new JmsSession(connection.createSession(false, 2));
    }
}

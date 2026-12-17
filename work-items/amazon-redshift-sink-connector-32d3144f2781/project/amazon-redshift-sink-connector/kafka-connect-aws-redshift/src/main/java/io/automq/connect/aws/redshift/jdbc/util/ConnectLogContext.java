package io.automq.connect.aws.redshift.jdbc.util;

import org.slf4j.MDC;

import java.util.Objects;

public class ConnectLogContext implements AutoCloseable {
    private static final String CONNECTOR_MDC_CONTEXT = "connector.context";
    private final String previousThreadContext;
    private final String prefix;

    public ConnectLogContext(String threadLogContext) {
        Objects.requireNonNull(threadLogContext);
        this.previousThreadContext = MDC.get("connector.context");
        if (this.previousThreadContext != null) {
            String newThreadContext =
                appendConnectMdcContext(this.previousThreadContext, threadLogContext);
            MDC.put("connector.context", newThreadContext);
            this.prefix = "";
        } else {
            this.prefix = String.format("%s ", threadLogContext);
        }
    }

    public String prefix() {
        return this.prefix;
    }

    @Override
    public void close() {
        if (this.previousThreadContext != null) {
            MDC.put("connector.context", this.previousThreadContext);
        }
    }

    protected static String appendConnectMdcContext(String existingContext, String suffix) {
        return existingContext.endsWith("] ") && existingContext.length() > 2
            ? existingContext.substring(0, existingContext.length() - 2) + "|" + suffix + "] "
            : existingContext + suffix;
    }
}

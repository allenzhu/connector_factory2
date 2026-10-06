package io.automq.connect.jms.core.source;

import org.apache.kafka.connect.source.SourceTask;

import java.util.Map;

import javax.jms.ConnectionFactory;

public abstract class AbstractJmsSourceTask<C extends BaseJmsSourceConnectorConfig> extends SourceTask {
    public static final String TASK_ID_CONFIG_NAME = "task.jms.id";

    protected abstract C config(Map<String, String> var1);

    protected abstract RecordConverter converter();

    protected abstract ConnectionFactory connectionFactory();

    protected boolean isRetriable(Throwable t) {
        return false;
    }
}

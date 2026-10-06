package io.automq.connect.http.operation;

import io.automq.connect.http.config.HttpSourceConnectorConfig;
import io.automq.connect.operations.http.operation.HttpOperationContext;
import io.automq.connect.utils.collect.Destination;

import org.apache.http.nio.client.HttpAsyncClient;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.source.SourceRecord;

import java.util.Map;

public class GenericHttpOperationContext extends HttpOperationContext<HttpSourceConnectorConfig> {
    public GenericHttpOperationContext(
            HttpSourceConnectorConfig config,
            String entityName,
            Map<String, ?> entityPartition,
            Destination<SourceRecord> recordQueue,
            HttpAsyncClient client,
            Time clock) {
        super(
                config,
                entityName,
                config.topicName(entityName),
                entityPartition,
                recordQueue,
                client,
                clock);
    }
}

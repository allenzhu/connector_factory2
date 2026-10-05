package io.automq.connect.cloud.storage.source;

import io.automq.connect.utils.Version;
import io.automq.connect.utils.validators.all.ConfigValidation;

import org.apache.kafka.common.config.Config;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceConnectorContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.OptionalInt;

public abstract class CompositeSourceConnector extends SourceConnector {
    private StorageSourceConnector internal;
    private static Logger log = LoggerFactory.getLogger(CompositeSourceConnector.class);

    protected abstract StorageSourceConnector newGenericSourceConnector();

    protected abstract StorageSourceConnector newRestoreSourceConnector();

    protected abstract ConfigValidation configValidator(Map<String, String> var1);

    public void initialize(ConnectorContext ctx) {
        this.context = ctx;
        if (this.internal != null) {
            this.internal.initialize((SourceConnectorContext) ctx);
        }
    }

    public void initialize(ConnectorContext ctx, List<Map<String, String>> taskConfigs) {
        this.context = ctx;
        if (this.internal != null) {
            this.internal.initialize((SourceConnectorContext) ctx, taskConfigs);
        }
    }

    public void start(Map<String, String> map) {
        StorageSourceConnectorConfig.Mode mode =
            StorageSourceConnectorConfig.Mode.of(
                map.getOrDefault("mode", StorageSourceConnectorConfig.MODE_DEFAULT));
        switch (mode) {
            case GENERIC:
            {
                this.internal = this.newGenericSourceConnector();
                break;
            }
            default:
            {
                this.internal = this.newRestoreSourceConnector();
            }
        }
        this.internal.initialize(this.context());
        this.internal.start(map);
    }

    public Class<? extends Task> taskClass() {
        return this.internal.taskClass();
    }

    public List<Map<String, String>> taskConfigs(int i) {
        return this.internal.taskConfigs(i);
    }

    public void stop() {
        if (this.internal != null) {
            this.internal.stop();
        }
    }

    public String version() {
        return Version.forClass(((Object) ((Object) this)).getClass());
    }

    public Config validate(Map<String, String> connectorConfigs) {
        String name = connectorConfigs.get("name");
        log.debug("Begin validating configuration for connector '{}'", (Object) name);
        Config results = this.configValidator(connectorConfigs).validate();
        OptionalInt errorCount = this.countErrors(results);
        log.debug(
            "Completed validating configuration for connector '{}': found {} errors",
            (Object) name,
            (Object) errorCount.orElse(-1));
        return results;
    }

    private OptionalInt countErrors(Config config) {
        return OptionalInt.of(
            config.configValues().stream()
                  .map(v -> v.errorMessages().size())
                  .reduce(0, Integer::sum));
    }
}

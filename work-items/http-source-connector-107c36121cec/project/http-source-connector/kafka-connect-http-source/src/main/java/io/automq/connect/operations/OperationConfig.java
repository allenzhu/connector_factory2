package io.automq.connect.operations;

import io.automq.connect.utils.ConfigKeys;
import io.automq.connect.utils.validators.Validators;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

public class OperationConfig extends AbstractConfig {
    public static final String MAX_BATCH_SIZE = "max.batch.size";
    public static final String MAX_BATCH_SIZE_DISPLAY = "Maximum Batch Size";
    public static final String MAX_BATCH_SIZE_DOC =
            "The maximum number of records that should be returned and written to Kafka at once.";
    public static final int MAX_BATCH_SIZE_DEFAULT = 100;
    public static final String MAX_INFLIGHT_REQUESTS = "max.in.flight.requests";
    public static final String MAX_INFLIGHT_REQUESTS_DISPLAY = "Maximum In Flight Requests";
    public static final String MAX_INFLIGHT_REQUESTS_SIZE_DOC =
            "The maximum number of requests that may be in-flight at once.";
    public static final int MAX_INFLIGHT_REQUESTS_DEFAULT = 10;
    public static final String MAX_POLL_INTERVAL_MS = "max.poll.interval.ms";
    public static final String MAX_POLL_INTERVAL_MS_DOC =
            "The time in milliseconds to wait while polling for a full batch of records.";
    public static final String MAX_POLL_INTERVAL_MS_DISPLAY = "Maximum Poll Interval (millis)";
    public static final long MAX_POLL_INTERVAL_MS_DEFAULT = 100L;
    public static final String REQUEST_INTERVAL_MS = "request.interval.ms";
    public static final String REQUEST_INTERVAL_MS_DOC =
            "The time in milliseconds to wait before checking for updated records. This is the"
                + " interval to wait between consecutive requests to source system. Caution:"
                + " setting this will overwrite any source-system specific delays specified for"
                + " entities internally by the connector";
    public static final String REQUEST_INTERVAL_MS_DISPLAY = "Request Interval (millis)";
    public static final String MAX_RETRIES = "max.retries";
    public static final String MAX_RETRIES_DOC =
            "The maximum number of times to retry on errors before failing the task.";
    public static final String MAX_RETRIES_DISPLAY = "Maximum Retries";
    public static final int MAX_RETRIES_DEFAULT = 10;
    public static final String RETRY_BACKOFF_MS = "retry.backoff.ms";
    public static final String RETRY_BACKOFF_MS_DOC =
            "The time in milliseconds to wait following an error before a retry attempt is made.";
    public static final String RETRY_BACKOFF_MS_DISPLAY = "Retry Backoff (millis)";
    public static final int RETRY_BACKOFF_MS_DEFAULT =
            Math.toIntExact(TimeUnit.SECONDS.toMillis(3L));
    private final int maxBatchSize;
    private final int maxInFlightOperations;
    private final int maxRetries;
    private final Duration retryBackoff;
    private final Duration maxPollInterval;
    private final Duration requestInterval;

    static ConfigKeys config() {
        ConfigKeys keys = new ConfigKeys();
        OperationConfig.addLimits(keys, "Limits");
        OperationConfig.addRetries(keys, "Retries");
        return keys;
    }

    public static void addLimits(ConfigKeys configKeys, String groupName) {
        configKeys
                .define(MAX_BATCH_SIZE, ConfigDef.Type.INT)
                .defaultValue((Object) 100)
                .documentation(MAX_BATCH_SIZE_DOC)
                .displayName(MAX_BATCH_SIZE_DISPLAY)
                .validator(
                        (ConfigDef.Validator)
                                Validators.between((Number) 1, (Number) Integer.MAX_VALUE))
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.SHORT)
                .end();
        configKeys
                .define(MAX_INFLIGHT_REQUESTS, ConfigDef.Type.INT)
                .defaultValue((Object) 10)
                .documentation(MAX_INFLIGHT_REQUESTS_SIZE_DOC)
                .displayName(MAX_INFLIGHT_REQUESTS_DISPLAY)
                .validator((ConfigDef.Validator) Validators.between((Number) 1, (Number) 200))
                .group(groupName)
                .importance(ConfigDef.Importance.HIGH)
                .width(ConfigDef.Width.SHORT)
                .end();
        configKeys
                .define(MAX_POLL_INTERVAL_MS, ConfigDef.Type.LONG)
                .defaultValue((Object) 100L)
                .documentation(MAX_POLL_INTERVAL_MS_DOC)
                .displayName(MAX_POLL_INTERVAL_MS_DISPLAY)
                .validator((ConfigDef.Validator) Validators.between((Number) 1, (Number) 300000))
                .group(groupName)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.SHORT)
                .end();
        configKeys
                .define(REQUEST_INTERVAL_MS, ConfigDef.Type.LONG)
                .documentation(REQUEST_INTERVAL_MS_DOC)
                .displayName(REQUEST_INTERVAL_MS_DISPLAY)
                .defaultValue(null)
                .validator(
                        (ConfigDef.Validator)
                                Validators.between((Number) 1, (Number) Integer.MAX_VALUE)
                                        .or((ConfigDef.Validator) Validators.nullOrBlank()))
                .group(groupName)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.SHORT)
                .end();
    }

    public static void addRetries(ConfigKeys configKeys, String groupName) {
        configKeys
                .define(MAX_RETRIES, ConfigDef.Type.INT)
                .defaultValue((Object) 10)
                .documentation(MAX_RETRIES_DOC)
                .displayName(MAX_RETRIES_DISPLAY)
                .validator(
                        (ConfigDef.Validator)
                                Validators.between((Number) 0, (Number) Integer.MAX_VALUE))
                .group(groupName)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.SHORT)
                .end();
        configKeys
                .define(RETRY_BACKOFF_MS, ConfigDef.Type.INT)
                .defaultValue((Object) RETRY_BACKOFF_MS_DEFAULT)
                .documentation(RETRY_BACKOFF_MS_DOC)
                .displayName(RETRY_BACKOFF_MS_DISPLAY)
                .validator(
                        (ConfigDef.Validator)
                                Validators.between((Number) 0, (Number) Integer.MAX_VALUE))
                .group(groupName)
                .importance(ConfigDef.Importance.MEDIUM)
                .width(ConfigDef.Width.SHORT)
                .end();
    }

    public OperationConfig(Map<?, ?> originals) {
        this(OperationConfig.config().toConfigDef(), originals);
    }

    protected OperationConfig(ConfigDef configDef, Map<?, ?> originals) {
        super(configDef, originals);
        this.maxBatchSize = this.getIntOrDefault(configDef, MAX_BATCH_SIZE, 100);
        this.maxInFlightOperations = this.getIntOrDefault(configDef, MAX_INFLIGHT_REQUESTS, 10);
        this.maxPollInterval =
                Duration.ofMillis(this.getLongOrDefault(configDef, MAX_POLL_INTERVAL_MS, 100L));
        Long requestIntervalConfigValue =
                this.getLongOrDefault(configDef, REQUEST_INTERVAL_MS, null);
        this.requestInterval =
                Objects.nonNull(requestIntervalConfigValue)
                        ? Duration.ofMillis(requestIntervalConfigValue)
                        : null;
        this.retryBackoff =
                Duration.ofMillis(
                        this.getIntOrDefault(configDef, RETRY_BACKOFF_MS, RETRY_BACKOFF_MS_DEFAULT)
                                .intValue());
        this.maxRetries = this.getIntOrDefault(configDef, MAX_RETRIES, 10);
    }

    public int maxBatchSize() {
        return this.maxBatchSize;
    }

    public int maxInflightOperations() {
        return this.maxInFlightOperations;
    }

    public Duration maxPollInterval() {
        return this.maxPollInterval;
    }

    public Duration requestInterval() {
        return this.requestInterval;
    }

    public int maxRetries() {
        return this.maxRetries;
    }

    public Duration retryBackoff() {
        return this.retryBackoff;
    }

    protected Integer getIntOrDefault(ConfigDef configDef, String key, Integer defaultValue) {
        if (configDef.configKeys().containsKey(key)) {
            return this.getInt(key);
        }
        return defaultValue;
    }

    protected Long getLongOrDefault(ConfigDef configDef, String key, Long defaultValue) {
        if (configDef.configKeys().containsKey(key)) {
            return this.getLong(key);
        }
        return defaultValue;
    }
}

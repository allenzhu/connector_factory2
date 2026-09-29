package io.automq.provider.integration.common;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

public abstract class CredentialProviderConfig extends AbstractConfig {
    public static final String K8S_NAMESPACE_CONFIG = "k8s.namespace";
    public static final String K8S_SERVICE_ACCOUNT_NAME_CONFIG = "k8s.service.account.name";
    public static final String K8S_TOKEN_EXPIRATION_SECONDS_CONFIG = "k8s.token.expiration.seconds";
    public static final String PROVIDER_INTEGRATION_MAX_RETRIES_CONFIG =
        "provider.integration.max.retries";
    public static final String PROVIDER_INTEGRATION_RETRY_DELAY_CONFIG =
        "provider.integration.retry.delay.millis";
    public static final String RESOURCE_CRN_CONFIG = "resource.crn";
    public static final String PROVIDER_INTEGRATION_ID_CONFIG = "provider.integration.id";

    protected CredentialProviderConfig(ConfigDef config, Map<?, ?> originals) {
        // The connector passes its complete settings map, which can include account credentials.
        super(config, originals, false);
    }

    public static ConfigDef addCommonConfigProperties(ConfigDef configDef) {
        return configDef
                        .define(
                            K8S_NAMESPACE_CONFIG,
                            ConfigDef.Type.STRING,
                            "",
                            ConfigDef.Importance.HIGH,
                            "The Kubernetes namespace where the service account resides for"
                                + " TokenRequest API.")
                        .define(
                            K8S_SERVICE_ACCOUNT_NAME_CONFIG,
                            ConfigDef.Type.STRING,
                            "",
                            ConfigDef.Importance.HIGH,
                            "The Kubernetes service account name for TokenRequest API.")
                        .define(
                            K8S_TOKEN_EXPIRATION_SECONDS_CONFIG,
                            ConfigDef.Type.LONG,
                            600L,
                            ConfigDef.Importance.MEDIUM,
                            "The expiration time in seconds for tokens generated via TokenRequest API.")
                        .define(
                            PROVIDER_INTEGRATION_MAX_RETRIES_CONFIG,
                            ConfigDef.Type.INT,
                            5,
                            ConfigDef.Importance.LOW,
                            "The maximum number of retries for provider integration operations.")
                        .define(
                            PROVIDER_INTEGRATION_RETRY_DELAY_CONFIG,
                            ConfigDef.Type.INT,
                            2000,
                            ConfigDef.Importance.LOW,
                            "The initial retry delay in milliseconds for provider integration"
                                + " operations.")
                        .define(
                            RESOURCE_CRN_CONFIG,
                            ConfigDef.Type.STRING,
                            "",
                            ConfigDef.Importance.HIGH,
                            "The Confluent Cloud Resource Name (CRN) for the resource.")
                        .define(
                            PROVIDER_INTEGRATION_ID_CONFIG,
                            ConfigDef.Type.STRING,
                            "",
                            ConfigDef.Importance.HIGH,
                            "The provider integration ID used as the HMAC key for the Kubernetes token"
                                + " audience.");
    }
}

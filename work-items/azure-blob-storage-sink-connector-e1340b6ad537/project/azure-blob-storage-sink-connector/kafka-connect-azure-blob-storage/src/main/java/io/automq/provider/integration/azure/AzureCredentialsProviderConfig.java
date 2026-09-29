package io.automq.provider.integration.azure;

import io.automq.provider.integration.common.CredentialProviderConfig;

import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

public class AzureCredentialsProviderConfig extends CredentialProviderConfig {
    public static final String AZURE_MT_APP_CLIENT_ID =
        "confluent.azure.multi.tenant.app.client.id";
    public static final String CUSTOMER_AZURE_TENANT_ID_CONFIG = "customer.azure.tenant.id";
    public static final String AZURE_TOKEN_SCOPE_CONFIG = "azure.token.scope";
    public static final String AZURE_TOKEN_SCOPE_DEFAULT = "https://management.azure.com/.default";

    public AzureCredentialsProviderConfig(Map<?, ?> originals) {
        super(config(), originals);
    }

    public static ConfigDef config() {
        return CredentialProviderConfig.addCommonConfigProperties(new ConfigDef())
                                       .define(
                                           AZURE_MT_APP_CLIENT_ID,
                                           ConfigDef.Type.STRING,
                                           "",
                                           ConfigDef.Importance.HIGH,
                                           "The Azure client ID of the multi-tenant application used to access Azure"
                                               + " resources.")
                                       .define(
                                           CUSTOMER_AZURE_TENANT_ID_CONFIG,
                                           ConfigDef.Type.STRING,
                                           "",
                                           ConfigDef.Importance.HIGH,
                                           "The Azure tenant ID where the application is registered.")
                                       .define(
                                           AZURE_TOKEN_SCOPE_CONFIG,
                                           ConfigDef.Type.STRING,
                                           AZURE_TOKEN_SCOPE_DEFAULT,
                                           ConfigDef.Importance.HIGH,
                                           "The scope for the Azure access token request.");
    }
}

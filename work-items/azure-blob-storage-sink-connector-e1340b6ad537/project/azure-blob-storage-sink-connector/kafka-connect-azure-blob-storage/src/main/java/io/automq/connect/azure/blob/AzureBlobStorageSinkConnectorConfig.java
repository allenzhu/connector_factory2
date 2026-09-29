package io.automq.connect.azure.blob;

import com.microsoft.azure.storage.blob.ICredentials;
import com.microsoft.azure.storage.blob.RequestRetryOptions;
import com.microsoft.azure.storage.blob.RetryPolicyType;
import io.automq.connect.azure.blob.storage.AzureBlobStorage;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig.EmptyStringValidator;
import io.automq.connect.azure.storage.format.avro.AvroFormat;
import io.automq.connect.azure.storage.format.bytearray.ByteArrayFormat;
import io.automq.connect.azure.storage.format.json.JsonFormat;
import io.automq.connect.azure.storage.format.parquet.ParquetFormat;
import io.automq.connect.util.StringUtils;
import io.automq.connect.utils.Strings;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.recommenders.VisibleCallback;
import io.automq.connect.utils.validators.Validators;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.Configurable;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Validator;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.kafka.common.config.types.Password;

public class AzureBlobStorageSinkConnectorConfig extends AzureStorageSinkConnectorConfig {
    private Map<String, String> rawSettings;
    public static final String ACCOUNT_NAME_CONFIG = "azblob.account.name";
    private static final String ACCOUNT_NAME_DOC = "The account name: Must be between 3-24 alphanumeric characters.";
    private static final String ACCOUNT_NAME_DISPLAY = "Account Name";
    public static final String ACCOUNT_KEY_CONFIG = "azblob.account.key";
    private static final String ACCOUNT_KEY_DOC = "The Azure Storage account key.";
    private static final String ACCOUNT_KEY_DISPLAY = "Account Key";
    public static final String CREDENTIALS_PROVIDER_CLASS_CONFIG = "credentials.provider.class";
    public static final String CONTAINER_NAME_CONFIG = "azblob.container.name";
    private static final String CONTAINER_NAME_DOC =
        "The container name. Must be between 3-63 alphanumeric and '-' characters";
    private static final String CONTAINER_NAME_DISPLAY = "Container Name";
    private static final String CONTAINER_NAME_DEFAULT = "default";
    public static final String BLOCK_SIZE_CONFIG = "azblob.block.size";
    private static final String BLOCK_SIZE_DOC = "The block size of Azure multi-block uploads.";
    private static final String BLOCK_SIZE_DISPLAY = "Azure Block Size";
    private static final int BLOCK_SIZE_DEFAULT = 26214400;
    public static final String PROXY_URL_CONFIG = "azblob.proxy.url";
    private static final String PROXY_URL_DOC =
        "Azure proxy settings encoded in URL syntax. This property is meant to be used only if you need to access "
            + "Azure through a proxy.";
    private static final String PROXY_URL_DISPLAY = "Azure Proxy Settings";
    private static final String PROXY_URL_DEFAULT = "";
    public static final String PROXY_USER_CONFIG = "azblob.proxy.user";
    private static final String PROXY_USER_DOC = String.format(
        "Azure Proxy User. This property is meant to be  used only if you need to access Azure through a proxy. "
            + "Using ``%s`` instead of embedding the username and password in ``%s`` allows the password to be hidden "
            + "in the logs.",
        "azblob.proxy.user",
        "azblob.proxy.url"
    );
    private static final String PROXY_USER_DISPLAY = "Azure Proxy User";
    private static final String PROXY_USER_DEFAULT = null;
    public static final String PROXY_PASSWORD_CONFIG = "azblob.proxy.password";
    private static final String PROXY_PASSWORD_DOC = String.format(
        "Azure Proxy Password. This property is meant to be  used only if you need to access Azure through a proxy. "
            + "Using ``%s`` instead of embedding the username and password in ``%s`` allows the password to be hidden "
            + "in the logs.",
        "azblob.proxy.password",
        "azblob.proxy.url"
    );
    private static final String PROXY_PASSWORD_DISPLAY = "Azure Proxy Password";
    private static final Password PROXY_PASSWORD_DEFAULT = new Password(null);
    public static final String RETRY_TYPE_CONFIG = "azblob.retry.type";
    private static final String RETRY_TYPE_DISPLAY = "Retry Policy Type";
    private static final String RETRY_TYPE_DEFAULT = RetryPolicyType.EXPONENTIAL.name();
    public static final String MAX_RETRIES_CONFIG = "azblob.retry.retries";
    private static final String MAX_RETRIES_DOC =
        "Specifies the maximum number of retries attempts an operation will be tried before producing an error. "
            + "A value of 1 means 1 try and 1 retries. The actual number of retry attempts is determined by the Azure "
            + "client based on multiple factors, including, but not limited to - the value of this parameter, type of "
            + "exception occurred, throttling settings of the underlying Azure client, etc.";
    private static final String MAX_RETRIES_DISPLAY = "Azure Blob Storage Max Retries";
    private static final int MAX_RETRIES_DEFAULT = 3;
    public static final String RETRY_BACKOFF_MS_CONFIG = "azblob.retry.backoff.ms";
    private static final String RETRY_BACKOFF_MS_DOC =
        "Specifies the amount of delay to use before retrying an operation in milliseconds. "
            + "The delay increases (exponentially or linearly) with each retry up to a maximum specified.";
    private static final String RETRY_BACKOFF_MS_DISPLAY = "Retry Backoff (ms)";
    private static final int RETRY_BACKOFF_MS_DEFAULT = 4000;
    public static final String RETRY_MAX_BACKOFF_MS_CONFIG = "azblob.retry.max.backoff.ms";
    private static final int RETRY_MAX_BACKOFF_MS_DEFAULT = 120000;
    private static final String RETRY_MAX_BACKOFF_MS_DOC =
        "Specifies the maximum delay in milliseconds allowed before retrying an operation.";
    private static final String RETRY_MAX_BACKOFF_MS_DISPLAY = "Retry Max Backoff (ms)";
    private static final String RETRY_TYPE_DOC = String.format(
        "The policy specifying the type of retry policy to use. Should be either %s or %s. "
            + "An %s policy will start with a delay of '%s' then double for each retry up to a max in time (%s) or "
            + "total retries (%s). A %s policy will always just use '%s' as the delay up to a total number of tries "
            + "equal to '%s'.",
        RetryPolicyType.EXPONENTIAL.name(),
        RetryPolicyType.FIXED.name(),
        RetryPolicyType.EXPONENTIAL.name(),
        "azblob.retry.backoff.ms",
        "azblob.retry.max.backoff.ms",
        "azblob.retry.retries",
        "azblob.retry.backoff.ms",
        RetryPolicyType.FIXED.name(),
        "azblob.retry.retries"
    );
    public static final String CONNECTION_TIMEOUT_MS_CONFIG = "azblob.connection.timeout.ms";
    private static final int CONNECTION_TIMEOUT_MS_DEFAULT = (int)TimeUnit.SECONDS.toMillis(30L);
    private static final String CONNECTION_TIMEOUT_MS_DOC =
        "Indicates the maximum time allowed for any single try of an HTTP request. "
            + "NOTE: When transferring large amounts of data, the default value will probably not be sufficient. "
            + "You should override this value based on the bandwidth available to the host machine and "
            + "proximity to the Storage service. A good starting point may be something like "
            + "(60 seconds per MB of anticipated-payload-size).";
    private static final String CONNECTION_TIMEOUT_MS_DISPLAY = "Request Try Timeout (ms)";
    public static final String RETRY_SECONDARY_HOST_CONFIG = "azblob.retry.secondary.host";
    private static final String RETRY_SECONDARY_HOST_DEFAULT = null;
    private static final String RETRY_SECONDARY_HOST_DOC =
        "If a secondaryHost is specified, retries will be tried against this host. "
            + "NOTE: Before setting this field, make sure you understand the issues around reading stale and "
            + "potentially-inconsistent data at "
            + "https://docs.microsoft.com/en-us/azure/storage/common/storage-designing-ha-apps-with-ragrs";
    private static final String RETRY_SECONDARY_HOST_DISPLAY = "Azure Retry Secondary Host";
    private static final String STORAGE_CLASS_DOC =
        "The underlying storage layer. The default value will work with Azure Blob Storage, "
            + "however, this can be used to specify an alternative custom storage implementation.";
    private static final String STORE_URL_DOC =
        "Domain for accessing blob data in your Azure Storage account. "
            + "The default endpoint for Azure Blob Storage is ``storage-account-name``.blob.core.windows.net. ";
    public static final String AZ_WRITE_TIMEOUT = "azblob.write.timeout.ms";
    public static final long AZ_WRITE_TIMEOUT_DEFAULT = TimeUnit.SECONDS.toMillis(60L);
    public static final long AZ_READ_TIMEOUT_DEFAULT = TimeUnit.SECONDS.toMillis(20L);
    public static final String AZ_USER_AGENT_CONF = "connect.azblob.useragent";
    public static final String AZ_USER_AGENT_DEFAULT = "APN/1.0 Confluent/1.0 AzureBlobSink/";
    public static final String ENABLE_CONDITIONAL_WRITES_CONFIG = "enable.conditional.writes";
    private static final boolean ENABLE_CONDITIONAL_WRITES_DEFAULT = true;
    private static final String ENABLE_CONDITIONAL_WRITES_DOC =
        "Flag to control whether to enable conditional writes during multipart upload. "
            + "The config will be ignored if scheduled rotation is disabled by setting "
            + "`rotate.schedule.interval.ms` to -1 or the connector is configured to write kafka keys or headers "
            + "to Azure Blob Storage";
    private static final String ENABLE_CONDITIONAL_WRITES_DISPLAY = "Enable conditional writes during multipart upload";
    private static String AZURE_GROUP = "Azure";

    public AzureBlobStorageSinkConnectorConfig(Map<String, String> props) {
        this(configDef(), props);
        this.rawSettings = props;
    }

    private AzureBlobStorageSinkConnectorConfig(ConfigDef configDef, Map<String, String> props) {
        super(
            AzureBlobStorage.class,
            "The underlying storage layer. The default value will work with Azure Blob Storage, "
                + "however, this can be used to specify an alternative custom storage implementation.",
            "Domain for accessing blob data in your Azure Storage account. "
                + "The default endpoint for Azure Blob Storage is ``storage-account-name``.blob.core.windows.net. ",
            configDef,
            props
        );
        this.validateCredentialsConfiguration();
        this.addToGlobal(this);
    }

    private void validateCredentialsConfiguration() {
        String credentialsProviderClass = this.providerClass();
        Password accountKey = this.accountKey();
        boolean hasCredentialsProvider = credentialsProviderClass != null && !credentialsProviderClass.trim().isEmpty();
        boolean hasAccountKey = accountKey != null
            && accountKey.value() != null
            && !accountKey.value().trim().isEmpty();
        if (hasCredentialsProvider && hasAccountKey) {
            throw new ConfigException(
                "Cannot specify both credentials.provider.class and azblob.account.key. Please use either "
                    + "Microsoft Entra ID authentication (via credentials.provider.class) or Storage Account Key "
                    + "authentication (via azblob.account.key), but not both.",
                "azblob.account.key"
            );
        }

        if (!hasCredentialsProvider && !hasAccountKey) {
            throw new ConfigException(
                "Account key is required when using Storage Account Key authentication. Please provide "
                    + "azblob.account.key or configure Microsoft Entra ID authentication.",
                "azblob.account.key"
            );
        }
    }

    public static ConfigDef configDef() {
        ConfigDef configDef = AzureStorageSinkConnectorConfig.configDef(
            AzureBlobStorage.class,
            "The underlying storage layer. The default value will work with Azure Blob Storage, "
                + "however, this can be used to specify an alternative custom storage implementation.",
            "Domain for accessing blob data in your Azure Storage account. "
                + "The default endpoint for Azure Blob Storage is ``storage-account-name``.blob.core.windows.net. ",
            Arrays.asList(AvroFormat.class, ByteArrayFormat.class, JsonFormat.class, ParquetFormat.class)
        );
        addAzureConfigs(configDef);
        return configDef;
    }

    private static ConfigDef addAzureConfigs(ConfigDef configDef) {
        int orderInGroup = 0;
        return configDef.define(
            "azblob.account.name",
            Type.STRING,
            ConfigDef.NO_DEFAULT_VALUE,
            Validators.pattern("[a-z0-9]{3,24}"),
            Importance.HIGH,
            "The account name: Must be between 3-24 alphanumeric characters.",
            AZURE_GROUP,
            orderInGroup++,
            Width.LONG,
            "Account Name"
        )
            .define(
            "azblob.account.key",
            Type.PASSWORD,
            null,
            Importance.HIGH,
            "The Azure Storage account key.",
            AZURE_GROUP,
            orderInGroup++,
            Width.LONG,
            "Account Key"
        )
            .defineInternal(
            "credentials.provider.class",
            Type.STRING,
            null,
            new AzureBlobStorageSinkConnectorConfig.CredentialsProviderClassValidator(),
            Importance.LOW,
            ""
        )
            .define(
            "azblob.container.name",
            Type.STRING,
            "default",
            Validators.pattern("[a-z0-9\\-]{3,63}"),
            Importance.MEDIUM,
            "The container name. Must be between 3-63 alphanumeric and '-' characters",
            AZURE_GROUP,
            orderInGroup++,
            Width.LONG,
            "Container Name"
        )
            .define(
            "azblob.block.size",
            Type.INT,
            26214400,
            new AzureBlobStorageSinkConnectorConfig.BlockRange(),
            Importance.HIGH,
            "The block size of Azure multi-block uploads.",
            AZURE_GROUP,
            orderInGroup++,
            Width.LONG,
            "Azure Block Size"
        )
            .define(
            "azblob.retry.type",
            Type.STRING,
            RETRY_TYPE_DEFAULT,
            Validators.oneOfUppercase(RetryPolicyType.class).or(Validators.oneOfLowercase(RetryPolicyType.class)),
            Importance.LOW,
            RETRY_TYPE_DOC,
            AZURE_GROUP,
            orderInGroup++,
            Width.MEDIUM,
            "Retry Policy Type",
            Recommenders.enumValues(
                RetryPolicyType.class, VisibleCallback.ALWAYS_VISIBLE, Strings::toUpperCase, new RetryPolicyType[0]
            )
        )
            .define(
            "azblob.retry.retries",
            Type.INT,
            3,
            Range.atLeast(1),
            Importance.MEDIUM,
            "Specifies the maximum number of retries attempts an operation will be tried before producing an error. "
                + "A value of 1 means 1 try and 1 retries. The actual number of retry attempts is determined by the "
                + "Azure client based on multiple factors, including, but not limited to - the value of this "
                + "parameter, type of exception occurred, throttling settings of the underlying Azure client, etc.",
            AZURE_GROUP,
            orderInGroup++,
            Width.LONG,
            "Azure Blob Storage Max Retries"
        )
            .define(
            "azblob.connection.timeout.ms",
            Type.LONG,
            CONNECTION_TIMEOUT_MS_DEFAULT,
            Range.between(1L, 2147483647000L),
            Importance.MEDIUM,
            "Indicates the maximum time allowed for any single try of an HTTP request. "
                + "NOTE: When transferring large amounts of data, the default value will probably not be sufficient. "
                + "You should override this value based on the bandwidth available to the host machine and proximity "
                + "to the Storage service. A good starting point may be something like "
                + "(60 seconds per MB of anticipated-payload-size).",
            AZURE_GROUP,
            orderInGroup++,
            Width.SHORT,
            "Request Try Timeout (ms)"
        )
            .define(
            "azblob.retry.backoff.ms",
            Type.LONG,
            4000,
            Range.atLeast(0L),
            Importance.LOW,
            "Specifies the amount of delay to use before retrying an operation in milliseconds. "
                + "The delay increases (exponentially or linearly) with each retry up to a maximum specified.",
            AZURE_GROUP,
            orderInGroup++,
            Width.SHORT,
            "Retry Backoff (ms)"
        )
            .define(
            "azblob.retry.max.backoff.ms",
            Type.LONG,
            120000,
            Range.atLeast(1L),
            Importance.LOW,
            "Specifies the maximum delay in milliseconds allowed before retrying an operation.",
            AZURE_GROUP,
            orderInGroup++,
            Width.SHORT,
            "Retry Max Backoff (ms)"
        )
            .define(
            "azblob.retry.secondary.host",
            Type.STRING,
            RETRY_SECONDARY_HOST_DEFAULT,
            Validators.validUri(new String[]{"http", "https"}).or(new EmptyStringValidator()),
            Importance.LOW,
            "If a secondaryHost is specified, retries will be tried against this host. "
                + "NOTE: Before setting this field, make sure you understand the issues around reading stale and "
                + "potentially-inconsistent data at "
                + "https://docs.microsoft.com/en-us/azure/storage/common/storage-designing-ha-apps-with-ragrs",
            AZURE_GROUP,
            orderInGroup++,
            Width.LONG,
            "Azure Retry Secondary Host"
        )
            .define(
            "azblob.proxy.url",
            Type.STRING,
            "",
            Validators.validUri(new String[]{"http", "https"}).or(new EmptyStringValidator()),
            Importance.LOW,
            "Azure proxy settings encoded in URL syntax. This property is meant to be used only if you need to access "
                + "Azure through a proxy.",
            AZURE_GROUP,
            orderInGroup++,
            Width.LONG,
            "Azure Proxy Settings"
        )
            .define(
            "azblob.proxy.user",
            Type.STRING,
            PROXY_USER_DEFAULT,
            Importance.LOW,
            PROXY_USER_DOC,
            AZURE_GROUP,
            orderInGroup++,
            Width.LONG,
            "Azure Proxy User"
        )
            .define(
            "azblob.proxy.password",
            Type.PASSWORD,
            PROXY_PASSWORD_DEFAULT,
            Importance.LOW,
            PROXY_PASSWORD_DOC,
            AZURE_GROUP,
            orderInGroup++,
            Width.LONG,
            "Azure Proxy Password"
        )
            .define(
            "enable.conditional.writes",
            Type.BOOLEAN,
            true,
            Importance.LOW,
            "Flag to control whether to enable conditional writes during multipart upload. "
                + "The config will be ignored if scheduled rotation is disabled by setting "
                + "`rotate.schedule.interval.ms` to -1 or the connector is configured to write kafka keys or headers "
                + "to Azure Blob Storage",
            AZURE_GROUP,
            orderInGroup++,
            Width.SHORT,
            "Enable conditional writes during multipart upload"
        )
            .defineInternal("azblob.write.timeout.ms", Type.LONG, AZ_WRITE_TIMEOUT_DEFAULT, Importance.LOW)
            .defineInternal(
                "connect.azblob.useragent", Type.STRING, "APN/1.0 Confluent/1.0 AzureBlobSink/", Importance.LOW
            );
    }

    public Password accountKey() {
        return this.getPassword("azblob.account.key");
    }

    public String accountName() {
        return this.getString("azblob.account.name");
    }

    public int blockSize() {
        return this.getInt("azblob.block.size");
    }

    public String containerName() {
        return this.getString("azblob.container.name");
    }

    public String name() {
        return super.name() != null ? super.name() : "azblob-sink";
    }

    public Password proxyPassword() {
        return this.getPassword("azblob.proxy.password");
    }

    public String proxyUrl() {
        return this.getString("azblob.proxy.url");
    }

    public String proxyUser() {
        return this.getString("azblob.proxy.user");
    }

    public String providerClass() {
        String providerClass = this.getString("credentials.provider.class");
        return providerClass != null && providerClass.trim().isEmpty() ? null : providerClass;
    }

    public Map<String, String> rawSettings() {
        return this.rawSettings;
    }

    public RequestRetryOptions requestRetryOptions() {
        return new RequestRetryOptions(
            RetryPolicyType.valueOf(this.getString("azblob.retry.type").toUpperCase()),
            this.getInt("azblob.retry.retries") + 1,
            Math.toIntExact(this.getLong("azblob.connection.timeout.ms") / 1000L),
            this.getLong("azblob.retry.backoff.ms"),
            this.getLong("azblob.retry.max.backoff.ms"),
            this.getString("azblob.retry.secondary.host")
        );
    }

    @SuppressWarnings("unchecked")
    public Class<? extends AzureBlobStorage> storageClass() {
        return (Class<? extends AzureBlobStorage>)(Class<?>)super.storageClass();
    }

    public String storeUrl() {
        String url = super.storeUrl();
        return StringUtils.isNotBlank(url)
            ? url
            : String.format("https://%s.blob.core.windows.net", this.accountName());
    }

    public String getUserAgent() {
        return this.getString("connect.azblob.useragent") + this.getConnectorVersion();
    }

    public boolean shouldEnableConditionalWrites() {
        return this.getBoolean("enable.conditional.writes") && this.getLong("rotate.schedule.interval.ms") != -1L;
    }

    public static void main(String[] args) {
        System.out.println(configDef().toEnrichedRst());
    }

    private static class BlockRange implements Validator {
        private static final int MIN_OF_5MB = 5242880;
        private static final int MAX_OF_100MB = 104857600;

        private BlockRange() {
        }

        public void ensureValid(String name, Object value) {
            if (value == null) {
                throw new ConfigException(name, "[Null]", "Block size must be non-null");
            }

            Number number = (Number)value;
            if (number.longValue() < 5242880L) {
                throw new ConfigException(name, value, "Block size must be at least: 5242880 bytes (5MB)");
            }

            if (number.longValue() > 104857600L) {
                throw new ConfigException(name, value, "Block size must be no more: 104857600 bytes (~100MB)");
            }
        }

        @Override
        public String toString() {
            return "[5242880,...,104857600]";
        }
    }

    private static class CredentialsProviderClassValidator implements Validator {
        private CredentialsProviderClassValidator() {
        }

        public void ensureValid(String name, Object value) {
            if (value != null) {
                String credentialsProviderClass = (String)value;
                String trimmedClass = credentialsProviderClass.trim();
                if (!trimmedClass.isEmpty()) {
                    try {
                        Class<?> clazz = Class.forName(trimmedClass);
                        Constructor<?> constructor = clazz.getDeclaredConstructor();
                        Object credentialsProvider = constructor.newInstance();
                        if (!(credentialsProvider instanceof Configurable)) {
                            throw new ConfigException(
                                name,
                                value,
                                "Credentials provider class "
                                    + trimmedClass
                                    + " must implement "
                                    + Configurable.class.getName()
                            );
                        }

                        if (!(credentialsProvider instanceof ICredentials)) {
                            throw new ConfigException(
                                name,
                                value,
                                "Credentials provider class "
                                    + trimmedClass
                                    + " must implement "
                                    + ICredentials.class.getName()
                            );
                        }
                    } catch (ClassNotFoundException e) {
                        throw new ConfigException(name, value, "Credentials provider class not found: " + trimmedClass);
                    } catch (NoSuchMethodException e) {
                        throw new ConfigException(
                            name, value, "Credentials provider class must have a no-arg constructor: " + trimmedClass
                        );
                    } catch (InvocationTargetException | InstantiationException | IllegalAccessException e) {
                        throw new ConfigException(
                            name, value, "Failed to instantiate credentials provider class: " + trimmedClass
                        );
                    } catch (ConfigException e) {
                        throw e;
                    } catch (Exception e) {
                        throw new ConfigException(
                            name,
                            value,
                            "Failed to validate credentials provider class: " + trimmedClass + ". " + e.getMessage()
                        );
                    }
                }
            }
        }
    }
}

package io.automq.connect.azure.blob;

import com.microsoft.azure.storage.blob.ICredentials;
import com.microsoft.azure.storage.blob.RequestRetryOptions;
import com.microsoft.azure.storage.blob.RetryPolicyType;

import io.automq.connect.azure.blob.storage.AzureBlobStorage;
import io.automq.connect.azure.storage.AzureStorageSinkConnectorConfig;
import io.automq.connect.azure.storage.format.avro.AvroFormat;
import io.automq.connect.azure.storage.format.bytearray.ByteArrayFormat;
import io.automq.connect.azure.storage.format.json.JsonFormat;
import io.automq.connect.azure.storage.format.parquet.ParquetFormat;
import io.automq.connect.utils.Strings;
import io.automq.connect.utils.collect.ImmutableMap;
import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.recommenders.VisibleCallback;
import io.automq.connect.utils.validators.Validators;
import io.confluent.connect.storage.common.util.StringUtils;

import org.apache.kafka.common.Configurable;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.types.Password;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class AzureBlobStorageSinkConnectorConfig extends AzureStorageSinkConnectorConfig {
    private Map<String, String> rawSettings;
    public static final String ACCOUNT_NAME_CONFIG = "azblob.account.name";
    private static final String ACCOUNT_NAME_DOC =
            "The account name: Must be between 3-24 alphanumeric characters.";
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
    private static final int BLOCK_SIZE_DEFAULT = 0x1900000;
    public static final String PROXY_URL_CONFIG = "azblob.proxy.url";
    private static final String PROXY_URL_DOC =
            "Azure proxy settings encoded in URL syntax. This property is meant to be used only if"
                    + " you need to access Azure through a proxy.";
    private static final String PROXY_URL_DISPLAY = "Azure Proxy Settings";
    private static final String PROXY_URL_DEFAULT = "";
    public static final String PROXY_USER_CONFIG = "azblob.proxy.user";
    private static final String PROXY_USER_DOC =
            String.format(
                    "Azure Proxy User. This property is meant to be  used only if you need to"
                            + " access Azure through a proxy. Using ``%s`` instead of embedding the"
                            + " username and password in ``%s`` allows the password to be hidden in the"
                            + " logs.",
                    "azblob.proxy.user", "azblob.proxy.url");
    private static final String PROXY_USER_DISPLAY = "Azure Proxy User";
    private static final String PROXY_USER_DEFAULT = null;
    public static final String PROXY_PASSWORD_CONFIG = "azblob.proxy.password";
    private static final String PROXY_PASSWORD_DOC =
            String.format(
                    "Azure Proxy Password. This property is meant to be  used only if you need to"
                            + " access Azure through a proxy. Using ``%s`` instead of embedding the"
                            + " username and password in ``%s`` allows the password to be hidden in the"
                            + " logs.",
                    "azblob.proxy.password", "azblob.proxy.url");
    private static final String PROXY_PASSWORD_DISPLAY = "Azure Proxy Password";
    private static final Password PROXY_PASSWORD_DEFAULT = new Password(null);
    public static final String RETRY_TYPE_CONFIG = "azblob.retry.type";
    private static final String RETRY_TYPE_DISPLAY = "Retry Policy Type";
    private static final String RETRY_TYPE_DEFAULT = RetryPolicyType.EXPONENTIAL.name();
    public static final String MAX_RETRIES_CONFIG = "azblob.retry.retries";
    private static final String MAX_RETRIES_DOC =
            "Specifies the maximum number of retries attempts an operation will be tried before"
                    + " producing an error. A value of 1 means 1 try and 1 retries. The actual number"
                    + " of retry attempts is determined by the Azure client based on multiple factors,"
                    + " including, but not limited to - the value of this parameter, type of exception"
                    + " occurred, throttling settings of the underlying Azure client, etc.";
    private static final String MAX_RETRIES_DISPLAY = "Azure Blob Storage Max Retries";
    private static final int MAX_RETRIES_DEFAULT = 3;
    public static final String RETRY_BACKOFF_MS_CONFIG = "azblob.retry.backoff.ms";
    private static final String RETRY_BACKOFF_MS_DOC =
            "Specifies the amount of delay to use before retrying an operation in milliseconds. The"
                    + " delay increases (exponentially or linearly) with each retry up to a maximum"
                    + " specified.";
    private static final String RETRY_BACKOFF_MS_DISPLAY = "Retry Backoff (ms)";
    private static final int RETRY_BACKOFF_MS_DEFAULT = 4000;
    public static final String RETRY_MAX_BACKOFF_MS_CONFIG = "azblob.retry.max.backoff.ms";
    private static final int RETRY_MAX_BACKOFF_MS_DEFAULT = 120000;
    private static final String RETRY_MAX_BACKOFF_MS_DOC =
            "Specifies the maximum delay in milliseconds allowed before retrying an operation.";
    private static final String RETRY_MAX_BACKOFF_MS_DISPLAY = "Retry Max Backoff (ms)";
    private static final String RETRY_TYPE_DOC =
            String.format(
                    "The policy specifying the type of retry policy to use. Should be either %s or"
                            + " %s. An %s policy will start with a delay of '%s' then double for each"
                            + " retry up to a max in time (%s) or total retries (%s). A %s policy will"
                            + " always just use '%s' as the delay up to a total number of tries equal"
                            + " to '%s'.",
                    RetryPolicyType.EXPONENTIAL.name(),
                    RetryPolicyType.FIXED.name(),
                    RetryPolicyType.EXPONENTIAL.name(),
                    "azblob.retry.backoff.ms",
                    "azblob.retry.max.backoff.ms",
                    "azblob.retry.retries",
                    "azblob.retry.backoff.ms",
                    RetryPolicyType.FIXED.name(),
                    "azblob.retry.retries");
    public static final String CONNECTION_TIMEOUT_MS_CONFIG = "azblob.connection.timeout.ms";
    private static final int CONNECTION_TIMEOUT_MS_DEFAULT = (int) TimeUnit.SECONDS.toMillis(30L);
    private static final String CONNECTION_TIMEOUT_MS_DOC =
            "Indicates the maximum time allowed for any single try of an HTTP request. NOTE: When"
                    + " transferring large amounts of data, the default value will probably not be"
                    + " sufficient. You should override this value based on the bandwidth available to"
                    + " the host machine and proximity to the Storage service. A good starting point"
                    + " may be something like (60 seconds per MB of anticipated-payload-size).";
    private static final String CONNECTION_TIMEOUT_MS_DISPLAY = "Request Try Timeout (ms)";
    public static final String RETRY_SECONDARY_HOST_CONFIG = "azblob.retry.secondary.host";
    private static final String RETRY_SECONDARY_HOST_DEFAULT = null;
    private static final String RETRY_SECONDARY_HOST_DOC =
            "If a secondaryHost is specified, retries will be tried against this host. NOTE: Before"
                    + " setting this field, make sure you understand the issues around reading stale"
                    + " and potentially-inconsistent data at"
                    + " https://docs.microsoft.com/en-us/azure/storage/common/storage-designing-ha-apps-with-ragrs";
    private static final String RETRY_SECONDARY_HOST_DISPLAY = "Azure Retry Secondary Host";
    private static final String STORAGE_CLASS_DOC =
            "The underlying storage layer. The default value will work with Azure Blob Storage,"
                    + " however, this can be used to specify an alternative custom storage"
                    + " implementation.";
    private static final String STORE_URL_DOC =
            "Domain for accessing blob data in your Azure Storage account. The default endpoint for"
                    + " Azure Blob Storage is ``storage-account-name``.blob.core.windows.net. ";
    public static final String AZ_WRITE_TIMEOUT = "azblob.write.timeout.ms";
    public static final long AZ_WRITE_TIMEOUT_DEFAULT = TimeUnit.SECONDS.toMillis(60L);
    public static final long AZ_READ_TIMEOUT_DEFAULT = TimeUnit.SECONDS.toMillis(20L);
    public static final String AZ_USER_AGENT_CONF = "connect.azblob.useragent";
    public static final String AZ_USER_AGENT_DEFAULT = "APN/1.0 Confluent/1.0 AzureBlobSink/";
    public static final String ENABLE_CONDITIONAL_WRITES_CONFIG = "enable.conditional.writes";
    private static final boolean ENABLE_CONDITIONAL_WRITES_DEFAULT = true;
    private static final String ENABLE_CONDITIONAL_WRITES_DOC =
            "Flag to control whether to enable conditional writes during multipart upload. The"
                    + " config will be ignored if scheduled rotation is disabled by setting"
                    + " `rotate.schedule.interval.ms` to -1 or the connector is configured to write"
                    + " kafka keys or headers to Azure Blob Storage";
    private static final String ENABLE_CONDITIONAL_WRITES_DISPLAY =
            "Enable conditional writes during multipart upload";
    private static String AZURE_GROUP = "Azure";
    private static final Map<String, String> FORMAT_DICTIONARY =
            ImmutableMap.of(
                    "io.automq.connect.azure.blob.format.avro.AvroFormat",
                    AvroFormat.class.getName(),
                    "io.automq.connect.azure.blob.format.bytearray.ByteArrayFormat",
                    ByteArrayFormat.class.getName(),
                    "io.automq.connect.azure.blob.format.json.JsonFormat",
                    JsonFormat.class.getName(),
                    "io.automq.connect.azure.blob.format.parquet.ParquetFormat",
                    ParquetFormat.class.getName());

    public AzureBlobStorageSinkConnectorConfig(Map<String, String> props) {
        this(
                AzureBlobStorageSinkConnectorConfig.configDef(),
                AzureBlobStorageSinkConnectorConfig.replaceOldFormatClassesWithNew(props));
        this.rawSettings = props;
    }

    private AzureBlobStorageSinkConnectorConfig(ConfigDef configDef, Map<String, String> props) {
        super(AzureBlobStorage.class, STORAGE_CLASS_DOC, STORE_URL_DOC, configDef, props);
        this.validateCredentialsConfiguration();
        this.addToGlobal(this);
    }

    private void validateCredentialsConfiguration() {
        boolean hasAccountKey;
        String credentialsProviderClass = this.providerClass();
        Password accountKey = this.accountKey();
        boolean hasCredentialsProvider =
                credentialsProviderClass != null && !credentialsProviderClass.trim().isEmpty();
        boolean bl =
                hasAccountKey =
                        accountKey != null
                                && accountKey.value() != null
                                && !accountKey.value().trim().isEmpty();
        if (hasCredentialsProvider && hasAccountKey) {
            throw new ConfigException(
                    "Cannot specify both credentials.provider.class and azblob.account.key. Please"
                            + " use either Microsoft Entra ID authentication (via"
                            + " credentials.provider.class) or Storage Account Key authentication (via"
                            + " azblob.account.key), but not both.",
                    (Object) ACCOUNT_KEY_CONFIG);
        }
        if (!hasCredentialsProvider && !hasAccountKey) {
            throw new ConfigException(
                    "Account key is required when using Storage Account Key authentication. Please"
                            + " provide azblob.account.key or configure Microsoft Entra ID"
                            + " authentication.",
                    (Object) ACCOUNT_KEY_CONFIG);
        }
    }

    public static ConfigDef configDef() {
        ConfigDef configDef =
                AzureStorageSinkConnectorConfig.configDef(
                        AzureBlobStorage.class,
                        STORAGE_CLASS_DOC,
                        STORE_URL_DOC,
                        Arrays.asList(
                                AvroFormat.class,
                                ByteArrayFormat.class,
                                JsonFormat.class,
                                ParquetFormat.class));
        AzureBlobStorageSinkConnectorConfig.addAzureConfigs(configDef);
        return configDef;
    }

    private static ConfigDef addAzureConfigs(ConfigDef configDef) {
        int orderInGroup = 0;
        return configDef
                .define(
                        ACCOUNT_NAME_CONFIG,
                        ConfigDef.Type.STRING,
                        ConfigDef.NO_DEFAULT_VALUE,
                        (ConfigDef.Validator) Validators.pattern("[a-z0-9]{3,24}"),
                        ConfigDef.Importance.HIGH,
                        ACCOUNT_NAME_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.LONG,
                        ACCOUNT_NAME_DISPLAY)
                .define(
                        ACCOUNT_KEY_CONFIG,
                        ConfigDef.Type.PASSWORD,
                        null,
                        ConfigDef.Importance.HIGH,
                        ACCOUNT_KEY_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.LONG,
                        ACCOUNT_KEY_DISPLAY)
                .defineInternal(
                        CREDENTIALS_PROVIDER_CLASS_CONFIG,
                        ConfigDef.Type.STRING,
                        null,
                        (ConfigDef.Validator) new CredentialsProviderClassValidator(),
                        ConfigDef.Importance.LOW,
                        PROXY_URL_DEFAULT)
                .define(
                        CONTAINER_NAME_CONFIG,
                        ConfigDef.Type.STRING,
                        (Object) CONTAINER_NAME_DEFAULT,
                        (ConfigDef.Validator) Validators.pattern("[a-z0-9\\-]{3,63}"),
                        ConfigDef.Importance.MEDIUM,
                        CONTAINER_NAME_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.LONG,
                        CONTAINER_NAME_DISPLAY)
                .define(
                        BLOCK_SIZE_CONFIG,
                        ConfigDef.Type.INT,
                        (Object) 0x1900000,
                        (ConfigDef.Validator) new BlockRange(),
                        ConfigDef.Importance.HIGH,
                        BLOCK_SIZE_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.LONG,
                        BLOCK_SIZE_DISPLAY)
                .define(
                        RETRY_TYPE_CONFIG,
                        ConfigDef.Type.STRING,
                        (Object) RETRY_TYPE_DEFAULT,
                        (ConfigDef.Validator)
                                Validators.oneOfUppercase(RetryPolicyType.class)
                                        .or(Validators.oneOfLowercase(RetryPolicyType.class)),
                        ConfigDef.Importance.LOW,
                        RETRY_TYPE_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.MEDIUM,
                        RETRY_TYPE_DISPLAY,
                        Recommenders.enumValues(
                                RetryPolicyType.class,
                                VisibleCallback.ALWAYS_VISIBLE,
                                Strings::toUpperCase,
                                new RetryPolicyType[0]))
                .define(
                        MAX_RETRIES_CONFIG,
                        ConfigDef.Type.INT,
                        (Object) 3,
                        (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 1),
                        ConfigDef.Importance.MEDIUM,
                        MAX_RETRIES_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.LONG,
                        MAX_RETRIES_DISPLAY)
                .define(
                        CONNECTION_TIMEOUT_MS_CONFIG,
                        ConfigDef.Type.LONG,
                        (Object) CONNECTION_TIMEOUT_MS_DEFAULT,
                        (ConfigDef.Validator)
                                ConfigDef.Range.between((Number) 1L, (Number) 2147483647000L),
                        ConfigDef.Importance.MEDIUM,
                        CONNECTION_TIMEOUT_MS_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.SHORT,
                        CONNECTION_TIMEOUT_MS_DISPLAY)
                .define(
                        RETRY_BACKOFF_MS_CONFIG,
                        ConfigDef.Type.LONG,
                        (Object) 4000,
                        (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 0L),
                        ConfigDef.Importance.LOW,
                        RETRY_BACKOFF_MS_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.SHORT,
                        RETRY_BACKOFF_MS_DISPLAY)
                .define(
                        RETRY_MAX_BACKOFF_MS_CONFIG,
                        ConfigDef.Type.LONG,
                        (Object) 120000,
                        (ConfigDef.Validator) ConfigDef.Range.atLeast((Number) 1L),
                        ConfigDef.Importance.LOW,
                        RETRY_MAX_BACKOFF_MS_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.SHORT,
                        RETRY_MAX_BACKOFF_MS_DISPLAY)
                .define(
                        RETRY_SECONDARY_HOST_CONFIG,
                        ConfigDef.Type.STRING,
                        (Object) RETRY_SECONDARY_HOST_DEFAULT,
                        (ConfigDef.Validator)
                                Validators.validUri("http", "https")
                                        .or(
                                                new AzureStorageSinkConnectorConfig
                                                        .EmptyStringValidator()),
                        ConfigDef.Importance.LOW,
                        RETRY_SECONDARY_HOST_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.LONG,
                        RETRY_SECONDARY_HOST_DISPLAY)
                .define(
                        PROXY_URL_CONFIG,
                        ConfigDef.Type.STRING,
                        (Object) PROXY_URL_DEFAULT,
                        (ConfigDef.Validator)
                                Validators.validUri("http", "https")
                                        .or(
                                                new AzureStorageSinkConnectorConfig
                                                        .EmptyStringValidator()),
                        ConfigDef.Importance.LOW,
                        PROXY_URL_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.LONG,
                        PROXY_URL_DISPLAY)
                .define(
                        PROXY_USER_CONFIG,
                        ConfigDef.Type.STRING,
                        (Object) PROXY_USER_DEFAULT,
                        ConfigDef.Importance.LOW,
                        PROXY_USER_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.LONG,
                        PROXY_USER_DISPLAY)
                .define(
                        PROXY_PASSWORD_CONFIG,
                        ConfigDef.Type.PASSWORD,
                        (Object) PROXY_PASSWORD_DEFAULT,
                        ConfigDef.Importance.LOW,
                        PROXY_PASSWORD_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.LONG,
                        PROXY_PASSWORD_DISPLAY)
                .define(
                        ENABLE_CONDITIONAL_WRITES_CONFIG,
                        ConfigDef.Type.BOOLEAN,
                        (Object) true,
                        ConfigDef.Importance.LOW,
                        ENABLE_CONDITIONAL_WRITES_DOC,
                        AZURE_GROUP,
                        orderInGroup++,
                        ConfigDef.Width.SHORT,
                        ENABLE_CONDITIONAL_WRITES_DISPLAY)
                .defineInternal(
                        AZ_WRITE_TIMEOUT,
                        ConfigDef.Type.LONG,
                        (Object) AZ_WRITE_TIMEOUT_DEFAULT,
                        ConfigDef.Importance.LOW)
                .defineInternal(
                        AZ_USER_AGENT_CONF,
                        ConfigDef.Type.STRING,
                        (Object) AZ_USER_AGENT_DEFAULT,
                        ConfigDef.Importance.LOW);
    }

    public Password accountKey() {
        return this.getPassword(ACCOUNT_KEY_CONFIG);
    }

    public String accountName() {
        return this.getString(ACCOUNT_NAME_CONFIG);
    }

    public int blockSize() {
        return this.getInt(BLOCK_SIZE_CONFIG);
    }

    public String containerName() {
        return this.getString(CONTAINER_NAME_CONFIG);
    }

    @Override
    public String name() {
        return super.name() != null ? super.name() : "azblob-sink";
    }

    public Password proxyPassword() {
        return this.getPassword(PROXY_PASSWORD_CONFIG);
    }

    public String proxyUrl() {
        return this.getString(PROXY_URL_CONFIG);
    }

    public String proxyUser() {
        return this.getString(PROXY_USER_CONFIG);
    }

    public String providerClass() {
        String providerClass = this.getString(CREDENTIALS_PROVIDER_CLASS_CONFIG);
        return providerClass != null && providerClass.trim().isEmpty() ? null : providerClass;
    }

    public Map<String, String> rawSettings() {
        return this.rawSettings;
    }

    public RequestRetryOptions requestRetryOptions() {
        return new RequestRetryOptions(
                RetryPolicyType.valueOf(this.getString(RETRY_TYPE_CONFIG).toUpperCase()),
                this.getInt(MAX_RETRIES_CONFIG) + 1,
                Math.toIntExact(this.getLong(CONNECTION_TIMEOUT_MS_CONFIG) / 1000L),
                this.getLong(RETRY_BACKOFF_MS_CONFIG),
                this.getLong(RETRY_MAX_BACKOFF_MS_CONFIG),
                this.getString(RETRY_SECONDARY_HOST_CONFIG));
    }

    @SuppressWarnings("unchecked")
    public Class<? extends AzureBlobStorage> storageClass() {
        return (Class<? extends AzureBlobStorage>) (Class<?>) super.storageClass();
    }

    @Override
    public String storeUrl() {
        String url = super.storeUrl();
        if (StringUtils.isNotBlank(url)) {
            return url;
        }
        return String.format("https://%s.blob.core.windows.net", this.accountName());
    }

    public String getUserAgent() {
        return this.getString(AZ_USER_AGENT_CONF) + this.getConnectorVersion();
    }

    public boolean shouldEnableConditionalWrites() {
        return this.getBoolean(ENABLE_CONDITIONAL_WRITES_CONFIG) != false
                && this.getLong("rotate.schedule.interval.ms") != -1L;
    }

    private static Map<String, String> replaceOldFormatClassesWithNew(Map<String, String> props) {
        String newFormat;
        if (props.containsKey("format.class")
                && StringUtils.isNotBlank(
                newFormat = FORMAT_DICTIONARY.get(props.get("format.class")))) {
            props.put("format.class", newFormat);
        }
        return props;
    }

    public static void main(String[] args) {
        System.out.println(AzureBlobStorageSinkConnectorConfig.configDef().toEnrichedRst());
    }

    private static class CredentialsProviderClassValidator implements ConfigDef.Validator {
        private CredentialsProviderClassValidator() {
        }

        public void ensureValid(String name, Object value) {
            if (value == null) {
                return;
            }
            String credentialsProviderClass = (String) value;
            String trimmedClass = credentialsProviderClass.trim();
            if (trimmedClass.isEmpty()) {
                return;
            }
            try {
                Class<?> clazz = Class.forName(trimmedClass);
                Constructor<?> constructor = clazz.getDeclaredConstructor(new Class[0]);
                Object credentialsProvider = constructor.newInstance(new Object[0]);
                if (!(credentialsProvider instanceof Configurable)) {
                    throw new ConfigException(
                            name,
                            value,
                            "Credentials provider class "
                                    + trimmedClass
                                    + " must implement "
                                    + Configurable.class.getName());
                }
                if (!(credentialsProvider instanceof ICredentials)) {
                    throw new ConfigException(
                            name,
                            value,
                            "Credentials provider class "
                                    + trimmedClass
                                    + " must implement "
                                    + ICredentials.class.getName());
                }
            } catch (ClassNotFoundException e) {
                throw new ConfigException(
                        "Credentials provider class not found for "
                                + name
                                + "="
                                + value
                                + ": "
                                + trimmedClass,
                        e);
            } catch (NoSuchMethodException e) {
                throw new ConfigException(
                        "Credentials provider class for "
                                + name
                                + "="
                                + value
                                + " must have a no-arg constructor: "
                                + trimmedClass,
                        e);
            } catch (IllegalAccessException
                    | InstantiationException
                    | InvocationTargetException e) {
                throw new ConfigException(
                        "Failed to instantiate credentials provider class for "
                                + name
                                + "="
                                + value
                                + ": "
                                + trimmedClass,
                        e);
            } catch (ConfigException e) {
                throw e;
            } catch (Exception e) {
                throw new ConfigException(
                        "Failed to validate credentials provider class for "
                                + name
                                + "="
                                + value
                                + ": "
                                + trimmedClass,
                        e);
            }
        }
    }

    private static class BlockRange implements ConfigDef.Validator {
        private static final int MIN_OF_5MB = 0x500000;
        private static final int MAX_OF_100MB = 0x6400000;

        private BlockRange() {
        }

        public void ensureValid(String name, Object value) {
            if (value == null) {
                throw new ConfigException(name, (Object) "[Null]", "Block size must be non-null");
            }
            Number number = (Number) value;
            if (number.longValue() < 0x500000L) {
                throw new ConfigException(
                        name, value, "Block size must be at least: 5242880 bytes (5MB)");
            }
            if (number.longValue() > 0x6400000L) {
                throw new ConfigException(
                        name, value, "Block size must be no more: 104857600 bytes (~100MB)");
            }
        }

        public String toString() {
            return "[5242880,...,104857600]";
        }
    }
}

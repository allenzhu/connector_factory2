package io.automq.connect.pinecone;

import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.validators.Validators;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.types.Password;

public class PineconeSinkConnectorConfig extends AbstractConfig {
    public static final String API_KEY_CONFIG = "pinecone.api.key";
    private static final String API_KEY_DISPLAY = "Pinecone API Key";
    private static final Object API_KEY_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    private static final String API_KEY_DOC = "API key required by the Pinecone Client to submit vector to Pinecone.";
    public static final String PINECONE_ENDPOINT_CONFIG = "pinecone.endpoint";
    private static final String PINECONE_ENDPOINT_DISPLAY = "Pinecone Endpoint";
    private static final Object PINECONE_ENDPOINT_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
    private static final String PINECONE_ENDPOINT_DOC = "Pinecone Endpoint URL to which vector will be upserted";
    public static final String NAMESPACE_CONFIG = "pinecone.namespace";
    private static final String NAMESPACE_DISPLAY = "Pinecone Namespace";
    private static final String NAMESPACE_DEFAULT = "";
    private static final String NAMESPACE_DOC = "Pinecone Namespace to which vector will be upserted";
    public static final String IS_AZURE_OPENAI_CONFIG = "pinecone.azure.openai";
    private static final String IS_AZURE_OPENAI_DISPLAY = "USE AZURE OPENAI";
    private static final Object IS_AZURE_OPENAI_DEFAULT = false;
    private static final String IS_AZURE_OPENAI_DOC = "Whether to use Azure OpenAI to generate Vector embeddings";
    public static final String OPENAI_ENDPOINT_CONFIG = "pinecone.openai.endpoint";
    private static final String OPENAI_ENDPOINT_DISPLAY = "OpenAI Endpoint";
    private static final String OPENAI_ENDPOINT_DEFAULT = "";
    private static final String OPENAI_ENDPOINT_DOC = "OpenAI Endpoint Url";
    public static final String OPENAI_API_KEY_CONFIG = "pinecone.openai.api.key";
    private static final String OPENAI_API_KEY_DISPLAY = "OpenAI API Key";
    private static final Object OPENAI_API_KEY_DEFAULT = "";
    private static final String OPENAI_API_KEY_DOC = "API key required by the OpenAI Client to generate " +
        "vector embedding.";
    public static final String OPENAI_DEPLOYMENT_CONFIG = "pinecone.openai.deployment";
    private static final String OPENAI_DEPLOYMENT_DISPLAY = "OpenAI Deployment Id";
    private static final String OPENAI_DEPLOYMENT_DEFAULT = "";
    private static final String OPENAI_DEPLOYMENT_DOC = "OpenAI Deployment ID or Model ID";
    public static final String BEHAVIOR_ON_ERROR_CONFIG = "behavior.on.error";
    public static final String BEHAVIOR_ON_ERROR_DISPLAY = "Behavior on error";
    public static final String BEHAVIOR_ON_ERROR_DOC = "The connector's behavior if the called OpenAI or P" +
        "inecone API returns an er" +
    "ror. Could be either FAIL/LOG/IGNORE";
    public static final String BEHAVIOR_ON_ERROR_DEFAULT = BehaviorOnError.FAIL.name();
    private final Password apiKey = this.getPassword("pinecone.api.key");
    private final String pineconeEndpoint = this.getString("pinecone.endpoint");
    private final String namespace = this.getString("pinecone.namespace");
    private final boolean isAzureOpenAi = this.getBoolean("pinecone.azure.openai");
    private final String openAiEndpoint = this.getString("pinecone.openai.endpoint");
    private final Password openAiApiKey = this.getPassword("pinecone.openai.api.key");
    private final String openAiDeploymentId = this.getString("pinecone.openai.deployment");
    private final BehaviorOnError behaviorOnError = BehaviorOnError.valueOf(this.getString("behavior.on.error")
        .toUpperCase(Locale.ROOT));

    public PineconeSinkConnectorConfig(Map<?, ?> originals) {
        super(PineconeSinkConnectorConfig.config(), originals);
    }

    public static ConfigDef config() {
        String pineconeGroup = "Pinecone";
        String openAiGroup = "OpenAI";
        String connectorGroup = "Connector";
        int orderInGroup = 0;
        ConfigDef result = new ConfigDef().define(PINECONE_ENDPOINT_CONFIG, ConfigDef.Type.STRING,
            PINECONE_ENDPOINT_DEFAULT, (ConfigDef.Validator)Validators.validUri((String[])new String[]{"https"}),
            ConfigDef.Importance.HIGH, PINECONE_ENDPOINT_DOC, pineconeGroup, orderInGroup++, ConfigDef.Width.LONG,
            PINECONE_ENDPOINT_DISPLAY).define(API_KEY_CONFIG, ConfigDef.Type.PASSWORD, API_KEY_DEFAULT,
            ConfigDef.Importance.HIGH, API_KEY_DOC, pineconeGroup, orderInGroup++, ConfigDef.Width.NONE,
            API_KEY_DISPLAY).define(NAMESPACE_CONFIG, ConfigDef.Type.STRING, (Object)"", ConfigDef.Importance.HIGH,
            NAMESPACE_DOC, pineconeGroup, orderInGroup++, ConfigDef.Width.NONE, NAMESPACE_DISPLAY)
            .define(IS_AZURE_OPENAI_CONFIG, ConfigDef.Type.BOOLEAN, IS_AZURE_OPENAI_DEFAULT, ConfigDef.Importance.LOW,
            IS_AZURE_OPENAI_DOC, openAiGroup, orderInGroup++, ConfigDef.Width.NONE, IS_AZURE_OPENAI_DISPLAY)
            .define(OPENAI_ENDPOINT_CONFIG, ConfigDef.Type.STRING, (Object)"", ConfigDef.Importance.LOW,
            OPENAI_ENDPOINT_DOC, openAiGroup, orderInGroup++, ConfigDef.Width.NONE, OPENAI_ENDPOINT_DISPLAY)
            .define(OPENAI_API_KEY_CONFIG, ConfigDef.Type.PASSWORD, OPENAI_API_KEY_DEFAULT, ConfigDef.Importance.HIGH,
            OPENAI_API_KEY_DOC, openAiGroup, orderInGroup++, ConfigDef.Width.NONE, OPENAI_API_KEY_DISPLAY)
            .define(OPENAI_DEPLOYMENT_CONFIG, ConfigDef.Type.STRING, (Object)"", ConfigDef.Importance.LOW,
            OPENAI_DEPLOYMENT_DOC, openAiGroup, orderInGroup++, ConfigDef.Width.NONE, OPENAI_DEPLOYMENT_DISPLAY)
            .define(BEHAVIOR_ON_ERROR_CONFIG, ConfigDef.Type.STRING, (Object)BEHAVIOR_ON_ERROR_DEFAULT, (
            ConfigDef.Validator)Validators.oneOfAnyCase((String[])BehaviorOnError.getNames()),
            ConfigDef.Importance.MEDIUM, BEHAVIOR_ON_ERROR_DOC, connectorGroup, orderInGroup++, ConfigDef.Width.NONE,
            BEHAVIOR_ON_ERROR_DISPLAY, Recommenders.enumValues(BehaviorOnError.class, new BehaviorOnError[0]));
        return result;
    }

    public String apiKey() {
        return this.apiKey.value();
    }

    public String pineconeEndpoint() {
        return this.pineconeEndpoint;
    }

    public String namespace() {
        return this.namespace;
    }

    public boolean isAzureOpenAi() {
        return this.isAzureOpenAi;
    }

    public String openAiEndpoint() {
        return this.openAiEndpoint;
    }

    public String openAiApiKey() {
        return this.openAiApiKey.value();
    }

    public String openAiDeploymentId() {
        return this.openAiDeploymentId;
    }

    public BehaviorOnError behaviorOnError() {
        return this.behaviorOnError;
    }

    public static void main(String[] args) {
        System.out.println(PineconeSinkConnectorConfig.config().toEnrichedRst());
    }

    public static enum BehaviorOnError {
        IGNORE,
        LOG,
        FAIL;


        public static String[] getNames() {
            return Arrays.stream(BehaviorOnError.class.getEnumConstants())
                .map(Enum::name).toArray(String[]::new);
        }
    }
}


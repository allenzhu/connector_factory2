package io.automq.connect.pinecone;

import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.validators.Validators;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;
import org.apache.kafka.common.config.types.Password;

public class PineconeSinkConnectorConfig extends AbstractConfig {
    public static final String API_KEY_CONFIG = "pinecone.api.key";
    public static final String PINECONE_ENDPOINT_CONFIG = "pinecone.endpoint";
    public static final String NAMESPACE_CONFIG = "pinecone.namespace";
    public static final String IS_AZURE_OPENAI_CONFIG = "pinecone.azure.openai";
    public static final String OPENAI_ENDPOINT_CONFIG = "pinecone.openai.endpoint";
    public static final String OPENAI_API_KEY_CONFIG = "pinecone.openai.api.key";
    public static final String OPENAI_DEPLOYMENT_CONFIG = "pinecone.openai.deployment";
    public static final String BEHAVIOR_ON_ERROR_CONFIG = "behavior.on.error";
    public static final String BEHAVIOR_ON_ERROR_DISPLAY = "Behavior on error";
    public static final String BEHAVIOR_ON_ERROR_DOC =
            "The connector's behavior if the called OpenAI or Pinecone API returns an error."
                    + " Could be either FAIL/LOG/IGNORE";
    public static final String BEHAVIOR_ON_ERROR_DEFAULT = BehaviorOnError.FAIL.name();

    private final Password apiKey = getPassword(API_KEY_CONFIG);
    private final String pineconeEndpoint = getString(PINECONE_ENDPOINT_CONFIG);
    private final String namespace = getString(NAMESPACE_CONFIG);
    private final boolean azureOpenAi = getBoolean(IS_AZURE_OPENAI_CONFIG);
    private final String openAiEndpoint = getString(OPENAI_ENDPOINT_CONFIG);
    private final Password openAiApiKey = getPassword(OPENAI_API_KEY_CONFIG);
    private final String openAiDeploymentId = getString(OPENAI_DEPLOYMENT_CONFIG);
    private final BehaviorOnError behaviorOnError =
            BehaviorOnError.valueOf(getString(BEHAVIOR_ON_ERROR_CONFIG).toUpperCase(Locale.ROOT));

    public PineconeSinkConnectorConfig(Map<?, ?> originals) {
        super(config(), originals);
    }

    public static ConfigDef config() {
        String pineconeGroup = "Pinecone";
        String openAiGroup = "OpenAI";
        String connectorGroup = "Connector";
        int orderInGroup = 0;
        return new ConfigDef()
                .define(
                        PINECONE_ENDPOINT_CONFIG,
                        Type.STRING,
                        ConfigDef.NO_DEFAULT_VALUE,
                        Validators.validUri("https"),
                        Importance.HIGH,
                        "Pinecone Endpoint URL to which vector will be upserted",
                        pineconeGroup,
                        orderInGroup++,
                        Width.LONG,
                        "Pinecone Endpoint")
                .define(
                        API_KEY_CONFIG,
                        Type.PASSWORD,
                        ConfigDef.NO_DEFAULT_VALUE,
                        Importance.HIGH,
                        "API key required by the Pinecone Client to submit vector to Pinecone.",
                        pineconeGroup,
                        orderInGroup++,
                        Width.NONE,
                        "Pinecone API Key")
                .define(
                        NAMESPACE_CONFIG,
                        Type.STRING,
                        "",
                        Importance.HIGH,
                        "Pinecone Namespace to which vector will be upserted",
                        pineconeGroup,
                        orderInGroup++,
                        Width.NONE,
                        "Pinecone Namespace")
                .define(
                        IS_AZURE_OPENAI_CONFIG,
                        Type.BOOLEAN,
                        false,
                        Importance.LOW,
                        "Whether to use Azure OpenAI to generate Vector embeddings",
                        openAiGroup,
                        orderInGroup++,
                        Width.NONE,
                        "USE AZURE OPENAI")
                .define(
                        OPENAI_ENDPOINT_CONFIG,
                        Type.STRING,
                        "",
                        Importance.LOW,
                        "OpenAI Endpoint Url",
                        openAiGroup,
                        orderInGroup++,
                        Width.NONE,
                        "OpenAI Endpoint")
                .define(
                        OPENAI_API_KEY_CONFIG,
                        Type.PASSWORD,
                        "",
                        Importance.HIGH,
                        "API key required by the OpenAI Client to generate vector embedding.",
                        openAiGroup,
                        orderInGroup++,
                        Width.NONE,
                        "OpenAI API Key")
                .define(
                        OPENAI_DEPLOYMENT_CONFIG,
                        Type.STRING,
                        "",
                        Importance.LOW,
                        "OpenAI Deployment ID or Model ID",
                        openAiGroup,
                        orderInGroup++,
                        Width.NONE,
                        "OpenAI Deployment Id")
                .define(
                        BEHAVIOR_ON_ERROR_CONFIG,
                        Type.STRING,
                        BEHAVIOR_ON_ERROR_DEFAULT,
                        Validators.oneOfAnyCase(BehaviorOnError.getNames()),
                        Importance.MEDIUM,
                        BEHAVIOR_ON_ERROR_DOC,
                        connectorGroup,
                        orderInGroup,
                        Width.NONE,
                        BEHAVIOR_ON_ERROR_DISPLAY,
                        Recommenders.enumValues(BehaviorOnError.class));
    }

    public String apiKey() {
        return apiKey.value();
    }

    public String pineconeEndpoint() {
        return pineconeEndpoint;
    }

    public String namespace() {
        return namespace;
    }

    public boolean isAzureOpenAi() {
        return azureOpenAi;
    }

    public String openAiEndpoint() {
        return openAiEndpoint;
    }

    public String openAiApiKey() {
        return openAiApiKey.value();
    }

    public String openAiDeploymentId() {
        return openAiDeploymentId;
    }

    public BehaviorOnError behaviorOnError() {
        return behaviorOnError;
    }

    public static void main(String[] args) {
        System.out.println(config().toEnrichedRst());
    }

    public enum BehaviorOnError {
        IGNORE,
        LOG,
        FAIL;

        public static String[] getNames() {
            return Arrays.stream(values()).map(Enum::name).toArray(String[]::new);
        }
    }
}

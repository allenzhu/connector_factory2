package io.automq.connect.pinecone;

import io.automq.connect.utils.recommenders.Recommenders;
import io.automq.connect.utils.validators.Validators;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import static org.apache.kafka.common.config.ConfigDef.Importance.HIGH;
import static org.apache.kafka.common.config.ConfigDef.Importance.LOW;
import static org.apache.kafka.common.config.ConfigDef.Importance.MEDIUM;
import static org.apache.kafka.common.config.ConfigDef.NO_DEFAULT_VALUE;
import static org.apache.kafka.common.config.ConfigDef.Type.BOOLEAN;
import static org.apache.kafka.common.config.ConfigDef.Type.PASSWORD;
import static org.apache.kafka.common.config.ConfigDef.Type.STRING;
import static org.apache.kafka.common.config.ConfigDef.Width.LONG;
import static org.apache.kafka.common.config.ConfigDef.Width.NONE;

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
        "The connector's behavior if the called OpenAI or Pinecone API returns an error. "
            + "Could be either FAIL/LOG/IGNORE";
    public static final String BEHAVIOR_ON_ERROR_DEFAULT = BehaviorOnError.FAIL.name();

    public PineconeSinkConnectorConfig(Map<?, ?> originals) {
        super(config(), originals);
    }

    public static ConfigDef config() {
        String pineconeGroup = "Pinecone";
        String openAiGroup = "OpenAI";
        String connectorGroup = "Connector";
        ConfigDef definition = new ConfigDef();
        definition.define(PINECONE_ENDPOINT_CONFIG, STRING, NO_DEFAULT_VALUE, Validators.validUri("https"), HIGH,
            "Pinecone Endpoint URL to which vector will be upserted", pineconeGroup, 0, LONG, "Pinecone Endpoint");
        definition.define(API_KEY_CONFIG, PASSWORD, NO_DEFAULT_VALUE, HIGH,
            "API key required by the Pinecone Client to submit vector to Pinecone.",
            pineconeGroup, 1, NONE, "Pinecone API Key");
        definition.define(NAMESPACE_CONFIG, STRING, "", HIGH, "Pinecone Namespace to which vector will be upserted",
            pineconeGroup, 2, NONE, "Pinecone Namespace");
        definition.define(IS_AZURE_OPENAI_CONFIG, BOOLEAN, false, LOW,
            "Whether to use Azure OpenAI to generate embeddings", openAiGroup, 3, NONE, "USE AZURE OPENAI");
        definition.define(OPENAI_ENDPOINT_CONFIG, STRING, "", LOW, "OpenAI Endpoint Url",
            openAiGroup, 4, NONE, "OpenAI Endpoint");
        definition.define(OPENAI_API_KEY_CONFIG, PASSWORD, "", HIGH,
            "API key required by the OpenAI Client for embeddings.", openAiGroup, 5, NONE, "OpenAI API Key");
        definition.define(OPENAI_DEPLOYMENT_CONFIG, STRING, "", LOW, "OpenAI Deployment ID or Model ID",
            openAiGroup, 6, NONE, "OpenAI Deployment Id");
        definition.define(BEHAVIOR_ON_ERROR_CONFIG, STRING, BEHAVIOR_ON_ERROR_DEFAULT,
            Validators.oneOfAnyCase(BehaviorOnError.getNames()), MEDIUM, BEHAVIOR_ON_ERROR_DOC,
            connectorGroup, 7, NONE, BEHAVIOR_ON_ERROR_DISPLAY, Recommenders.enumValues(BehaviorOnError.class));
        return definition;
    }

    public String apiKey() {
        return getPassword(API_KEY_CONFIG).value();
    }

    public String pineconeEndpoint() {
        return getString(PINECONE_ENDPOINT_CONFIG);
    }

    public String namespace() {
        return getString(NAMESPACE_CONFIG);
    }

    public boolean isAzureOpenAi() {
        return getBoolean(IS_AZURE_OPENAI_CONFIG);
    }

    public String openAiEndpoint() {
        return getString(OPENAI_ENDPOINT_CONFIG);
    }

    public String openAiApiKey() {
        return getPassword(OPENAI_API_KEY_CONFIG).value();
    }

    public String openAiDeploymentId() {
        return getString(OPENAI_DEPLOYMENT_CONFIG);
    }

    public BehaviorOnError behaviorOnError() {
        return BehaviorOnError.valueOf(getString(BEHAVIOR_ON_ERROR_CONFIG).toUpperCase(Locale.ROOT));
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

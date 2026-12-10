package io.automq.connect.pinecone;

import com.azure.ai.openai.OpenAIClient;
import com.azure.ai.openai.OpenAIClientBuilder;
import com.azure.ai.openai.models.EmbeddingItem;
import com.azure.ai.openai.models.Embeddings;
import com.azure.ai.openai.models.EmbeddingsOptions;
import com.azure.core.credential.AzureKeyCredential;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Lists;
import io.automq.connect.utils.Version;
import io.pinecone.configs.PineconeConfig;
import io.pinecone.configs.PineconeConnection;
import io.pinecone.proto.UpsertRequest;
import io.pinecone.proto.UpsertResponse;
import io.pinecone.proto.Vector;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PineconeSinkTask extends SinkTask {
    private static final Logger LOG = LoggerFactory.getLogger(PineconeSinkTask.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int OPENAI_BATCH_SIZE = 16;
    private static final String SOURCE_TAG = "confluent";

    private final VectorConverter vectorConverter = new VectorConverter();
    private PineconeSinkConnectorConfig config;
    private PineconeConnection pineconeConnection;
    private OpenAIClient openAiClient;

    @Override
    public void start(Map<String, String> settings) {
        config = new PineconeSinkConnectorConfig(settings);
        PineconeConfig pineconeConfig = new PineconeConfig(config.apiKey(), SOURCE_TAG);
        pineconeConfig.setHost(config.pineconeEndpoint());
        pineconeConnection = new PineconeConnection(pineconeConfig);
        if (config.isAzureOpenAi()) {
            openAiClient = new OpenAIClientBuilder()
                .credential(new AzureKeyCredential(config.openAiApiKey()))
                .endpoint(config.openAiEndpoint())
                .buildClient();
        }
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        LOG.debug("Records size: {}", records.size());
        if (records.isEmpty()) {
            return;
        }
        boolean azureMode = config.isAzureOpenAi();
        Map<SinkRecord, List<Float>> embeddings = azureMode ? embed(records) : Map.of();
        List<Vector> vectors = new ArrayList<>(records.size());
        for (SinkRecord record : records) {
            Object value = record.value();
            List<Float> embedding = embeddings.get(record);
            if (value instanceof Struct struct) {
                vectors.add(vectorConverter.extractVectorFromStruct(struct, azureMode, embedding));
            } else if (value instanceof Map<?, ?> map) {
                vectors.add(vectorConverter.extractVectorsFromMap(map, azureMode, embedding));
            } else if (value instanceof String text) {
                vectors.add(vectorConverter.extractVectorFromString(text, azureMode, embedding));
            } else {
                throw new DataException("Kafka value should be either of type Struct, Schemaless JSON or String.");
            }
        }
        UpsertRequest request = UpsertRequest.newBuilder()
            .addAllVectors(vectors)
            .setNamespace(config.namespace())
            .build();
        try {
            UpsertResponse response = pineconeConnection.getBlockingStub().upsert(request);
            LOG.debug("Upserted {} vectors into the index", response.getUpsertedCount());
            LOG.info("Successfully upserted {} records to Pinecone", records.size());
        } catch (Exception error) {
            LOG.error("Failed to upsert {} records to Pinecone", records.size(), error);
            if (config.behaviorOnError() == PineconeSinkConnectorConfig.BehaviorOnError.FAIL) {
                throw new ConnectException("Failed to upsert data", error);
            }
        }
    }

    private Map<SinkRecord, List<Float>> embed(Collection<SinkRecord> records) {
        Map<SinkRecord, List<Float>> embeddings = new HashMap<>();
        for (List<SinkRecord> batch : Lists.partition(new ArrayList<>(records), OPENAI_BATCH_SIZE)) {
            try {
                int index = 0;
                for (EmbeddingItem item : getEmbeddings(batch).getData()) {
                    embeddings.put(batch.get(index++), item.getEmbedding());
                }
            } catch (JsonProcessingException error) {
                LOG.error("Failed to serialize {} records for embeddings", batch.size(), error);
                throw new ConnectException("Failed to generate embeddings", error);
            }
        }
        return embeddings;
    }

    public Embeddings getEmbeddings(Collection<SinkRecord> records) throws JsonProcessingException {
        EmbeddingsOptions options = new EmbeddingsOptions(getRecordValueList(records));
        return openAiClient.getEmbeddings(config.openAiDeploymentId(), options);
    }

    public List<String> getRecordValueList(Collection<SinkRecord> records) throws JsonProcessingException {
        List<String> values = new ArrayList<>(records.size());
        for (SinkRecord record : records) {
            if (record.value() instanceof String text) {
                values.add(text);
            } else if (record.value() instanceof Map<?, ?> map) {
                values.add(MAPPER.writeValueAsString(map));
            } else if (record.value() instanceof Struct) {
                values.add(vectorConverter.convertRecordToPayloadString(record));
            }
        }
        return values;
    }

    @Override
    public void stop() {
        if (pineconeConnection != null) {
            pineconeConnection.close();
        }
    }

    @Override
    public String version() {
        return Version.forClass(getClass());
    }
}

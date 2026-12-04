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
import java.io.UnsupportedEncodingException;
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
    private static final Logger log = LoggerFactory.getLogger(PineconeSinkTask.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final int OPEN_AI_BATCH_SIZE = 16;
    private static final String SOURCE_TAG = "confluent";

    private final VectorConverter vectorConverter = new VectorConverter();
    private PineconeSinkConnectorConfig config;
    private PineconeConnection pineconeConnection;
    private OpenAIClient openAIClient;

    @Override
    public void start(Map<String, String> settings) {
        config = new PineconeSinkConnectorConfig(settings);
        PineconeConfig configuration = new PineconeConfig(config.apiKey(), SOURCE_TAG);
        configuration.setHost(config.pineconeEndpoint());
        pineconeConnection = new PineconeConnection(configuration);
        if (config.isAzureOpenAi()) {
            openAIClient =
                    new OpenAIClientBuilder()
                            .credential(new AzureKeyCredential(config.openAiApiKey()))
                            .endpoint(config.openAiEndpoint())
                            .buildClient();
        }
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        log.debug("Records size: {}", records.size());
        if (records.isEmpty()) {
            return;
        }

        List<Vector> upsertVectors = new ArrayList<>(records.size());
        Map<SinkRecord, List<Float>> embeddingMapping =
                config.isAzureOpenAi() ? generateEmbeddings(records) : Map.of();
        for (SinkRecord record : records) {
            upsertVectors.add(toVector(record, embeddingMapping.get(record)));
        }
        UpsertRequest request =
                UpsertRequest.newBuilder()
                        .addAllVectors(upsertVectors)
                        .setNamespace(config.namespace())
                        .build();
        try {
            log.debug("Upserting data to pinecone");
            UpsertResponse response = pineconeConnection.getBlockingStub().upsert(request);
            log.debug("Put {} vectors into the index", response.getUpsertedCount());
            log.info("Successfully upserted {} records to pinecone", records.size());
        } catch (Exception e) {
            log.error("Failed to upsert data:", e);
            if (config.behaviorOnError() == PineconeSinkConnectorConfig.BehaviorOnError.FAIL) {
                throw new ConnectException("Failed to upsert data:", e);
            }
        }
    }

    private Map<SinkRecord, List<Float>> generateEmbeddings(Collection<SinkRecord> records) {
        log.debug("Using OpenAi Mode - generating vector embeddings");
        Map<SinkRecord, List<Float>> mapping = new HashMap<>();
        for (List<SinkRecord> batch :
                Lists.partition(new ArrayList<>(records), OPEN_AI_BATCH_SIZE)) {
            Embeddings embeddings;
            try {
                embeddings = getEmbeddings(batch);
            } catch (JsonProcessingException | UnsupportedEncodingException e) {
                log.error("Failed to generate embeddings", e);
                throw new ConnectException("failed to generate embeddings: ", e);
            }
            int index = 0;
            for (EmbeddingItem item : embeddings.getData()) {
                mapping.put(batch.get(index), item.getEmbedding());
                index++;
            }
        }
        log.debug("Successfully fetched vector embeddings from OpenAI");
        return mapping;
    }

    @SuppressWarnings("unchecked")
    private Vector toVector(SinkRecord record, List<Float> embedding) {
        Object value = record.value();
        if (value instanceof Struct struct) {
            return vectorConverter.extractVectorFromStruct(
                    struct, config.isAzureOpenAi(), embedding);
        }
        if (value instanceof Map<?, ?> map) {
            return vectorConverter.extractVectorsFromMap(
                    (Map<String, Object>) map, config.isAzureOpenAi(), embedding);
        }
        if (value instanceof String json) {
            return vectorConverter.extractVectorFromString(json, config.isAzureOpenAi(), embedding);
        }
        throw new DataException(
                "Exception occurred while processing data. Kafka value should be either"
                        + " of type Struct, Schemaless JSON or String.");
    }

    public Embeddings getEmbeddings(Collection<SinkRecord> records)
            throws JsonProcessingException, UnsupportedEncodingException {
        EmbeddingsOptions options = new EmbeddingsOptions(getRecordValueList(records));
        return openAIClient.getEmbeddings(config.openAiDeploymentId(), options);
    }

    public List<String> getRecordValueList(Collection<SinkRecord> records)
            throws JsonProcessingException, UnsupportedEncodingException {
        List<String> values = new ArrayList<>();
        for (SinkRecord record : records) {
            Object value = record.value();
            if (value instanceof String text) {
                values.add(text);
            } else if (value instanceof Map<?, ?>) {
                values.add(OBJECT_MAPPER.writeValueAsString(value));
            } else if (value instanceof Struct) {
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

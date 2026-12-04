package io.automq.connect.pinecone;

import com.azure.ai.openai.OpenAIClient;
import com.azure.ai.openai.OpenAIClientBuilder;
import com.azure.ai.openai.models.EmbeddingItem;
import com.azure.ai.openai.models.Embeddings;
import com.azure.ai.openai.models.EmbeddingsOptions;
import com.azure.core.credential.AzureKeyCredential;
import com.azure.core.credential.KeyCredential;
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
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PineconeSinkTask extends SinkTask {
    private static final Logger log = LoggerFactory.getLogger(PineconeSinkTask.class);
    PineconeSinkConnectorConfig config;
    PineconeConnection pineconeConnection;
    OpenAIClient openAIClient;
    VectorConverter vectorConverter = new VectorConverter();
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final int openAIBatchSize = 16;
    private static final String SOURCE_TAG = "confluent";

    public void start(Map<String, String> settings) {
        this.config = new PineconeSinkConnectorConfig(settings);
        PineconeConfig configuration = new PineconeConfig(this.config.apiKey(), SOURCE_TAG);
        configuration.setHost(this.config.pineconeEndpoint());
        this.pineconeConnection = new PineconeConnection(configuration);
        if (this.config.isAzureOpenAi()) {
            this.openAIClient = new OpenAIClientBuilder().credential((KeyCredential)new AzureKeyCredential(this.config
                .openAiApiKey())).endpoint(this.config.openAiEndpoint()).buildClient();
        }
    }

    public void put(Collection<SinkRecord> records) {
        log.debug("Records size: {}", (Object)records.size());
        if (records.isEmpty()) {
            return;
        }
        ArrayList<Vector> upsertVectors = new ArrayList<Vector>();
        Map<SinkRecord, List<Float>> embeddingMapping = new HashMap<>();
        if (this.config.isAzureOpenAi()) {
            log.debug("Using OpenAi Mode - generating vector embeddings");
            ArrayList<SinkRecord> recordList = new ArrayList<SinkRecord>(records);
            List<List<SinkRecord>> batchedList = Lists.partition(recordList, 16);
            for (List<SinkRecord> batchList : batchedList) {
                Embeddings embeddings;
                try {
                    embeddings = this.getEmbeddings(batchList);
                }
                catch (JsonProcessingException | UnsupportedEncodingException e) {
                    log.error("failed to generate embeddings: ", e);
                    throw new ConnectException("failed to generate embeddings: ", e);
                }
                int i = 0;
                for (EmbeddingItem item : embeddings.getData()) {
                    embeddingMapping.put(batchList.get(i), item.getEmbedding());
                    ++i;
                }
            }
            log.debug("Successfully fetched vector embeddings from OpenAI");
        }
        for (SinkRecord record : records) {
            Vector vector;
            if (record.value() instanceof Struct) {
                vector = this.vectorConverter.extractVectorFromStruct((Struct)record.value(), this.config
                    .isAzureOpenAi(), (List)embeddingMapping.get(record));
            } else if (record.value() instanceof Map) {
                vector = this.vectorConverter.extractVectorsFromMap((Map)record.value(), this.config.isAzureOpenAi(), (
                    List)embeddingMapping.get(record));
            } else if (record.value() instanceof String) {
                vector = this.vectorConverter.extractVectorFromString((String)record.value(), this.config
                    .isAzureOpenAi(), (List)embeddingMapping.get(record));
            } else {
                throw new DataException("Exception occurred while processing data. Kafka value should be either of t" +
                "ype Struct, Schemaless JSON or String.");
            }
            upsertVectors.add(vector);
        }
        UpsertRequest request = UpsertRequest.newBuilder().addAllVectors(upsertVectors).setNamespace(this.config
            .namespace()).build();
        try {
            log.debug("Upserting data to pinecone");
            UpsertResponse upsertResponse = this.pineconeConnection.getBlockingStub().upsert(request);
            log.debug("Put " + upsertResponse.getUpsertedCount() + " vectors into the index");
            log.info("Successfully upserted {} records to pinecone", (Object)records.size());
        }
        catch (Exception ex) {
            log.error("Failed to upsert data:", (Throwable)ex);
            this.handleException(records, ex);
        }
    }

    public Embeddings getEmbeddings(Collection<SinkRecord> records) throws JsonProcessingException,
        UnsupportedEncodingException {
        EmbeddingsOptions embeddingsOptions = new EmbeddingsOptions(this.getRecordValueList(records));
        return this.openAIClient.getEmbeddings(this.config.openAiDeploymentId(), embeddingsOptions);
    }

    public List<String> getRecordValueList(Collection<SinkRecord> records) throws JsonProcessingException,
        UnsupportedEncodingException {
        ArrayList<String> values = new ArrayList<String>();
        for (SinkRecord record : records) {
            if (record.value() instanceof String) {
                values.add(record.value().toString());
                continue;
            }
            if (record.value() instanceof Map) {
                values.add(objectMapper.writeValueAsString(record.value()));
                continue;
            }
            if (!(record.value() instanceof Struct)) continue;
            values.add(this.vectorConverter.convertRecordToPayloadString(record));
        }
        return values;
    }

    private void handleException(Collection<SinkRecord> records, Exception ex) {
        if (PineconeSinkConnectorConfig.BehaviorOnError.FAIL.equals((Object)this.config.behaviorOnError())) {
            throw new ConnectException("Failed to upsert data:", (Throwable)ex);
        }
    }

    public Map<TopicPartition, OffsetAndMetadata> preCommit(Map<TopicPartition, OffsetAndMetadata> currentOffsets) {
        return super.preCommit(currentOffsets);
    }

    public void stop() {
        this.pineconeConnection.close();
    }

    public String version() {
        return Version.forClass(((Object)((Object)this)).getClass());
    }
}


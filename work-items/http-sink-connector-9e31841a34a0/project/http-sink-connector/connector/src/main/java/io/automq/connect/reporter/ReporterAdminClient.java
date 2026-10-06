package io.automq.connect.reporter;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

public class ReporterAdminClient {
    private Map<String, Object> adminConfig;
    private static final Logger log = LoggerFactory.getLogger(ReporterAdminClient.class);

    public ReporterAdminClient(Map<String, Object> adminConfig) {
        this.adminConfig = adminConfig;
    }

    AdminClient setUpAdminClient(Map<String, Object> adminConfig) {
        return AdminClient.create(adminConfig);
    }

    public boolean createTopic(NewTopic newTopic) throws ConnectException {
        String topicName = newTopic.name();
        boolean created = false;
        try (AdminClient adminClient = this.setUpAdminClient(this.adminConfig);) {
            try {
                adminClient.createTopics(Collections.singleton(newTopic)).all().get();
                log.info("Created topic {} for reporter.", (Object) topicName);
                created = true;
            } catch (ExecutionException e) {
                this.handleExecutionException(e, topicName);
            } catch (InterruptedException e) {
                throw new RetriableException(
                        "Could not create reporter topic " + topicName, (Throwable) e);
            }
            try {
                Map<String, TopicDescription> descriptions =
                        adminClient
                                .describeTopics(Collections.singleton(topicName))
                                .allTopicNames()
                                .get();
                TopicDescription topicDescription = descriptions.get(topicName);
                log.info("Using topic {}", (Object) topicDescription);
            } catch (InterruptedException | ExecutionException e) {
                log.warn(
                        "Unable to retrieve information for topic {}:",
                        (Object) topicName,
                        (Throwable) e);
            }
        }
        return created;
    }

    protected void handleExecutionException(ExecutionException e, String topicName)
            throws ConnectException {
        Throwable cause = e.getCause();
        if (cause instanceof TopicExistsException) {
            log.info("Found existing topic");
        } else if (cause instanceof UnsupportedVersionException) {
            log.warn(
                    "The target cluster does not support the CreateTopics API, so falling back to"
                            + " broker auto topic creation of topic {}",
                    (Object) topicName,
                    (Throwable) e);
        } else if (cause instanceof ClusterAuthorizationException) {
            log.warn(
                    "Not authorized to access cluster, so falling back to broker auto topic"
                            + " creation of topic {}",
                    (Object) topicName,
                    (Throwable) e);
        } else if (cause instanceof TopicAuthorizationException) {
            log.warn(
                    "Not authorized to create topics,so falling back to broker auto topic creation"
                            + " of topic {}",
                    (Object) topicName,
                    (Throwable) e);
        } else {
            if (cause instanceof TimeoutException) {
                throw new RetriableException(
                        "Timeout exceeded when managing topics:", (Throwable) e);
            }
            throw new ConnectException("Unable to manage topics:", (Throwable) e);
        }
    }
}

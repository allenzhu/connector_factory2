package io.automq.provider.integration.azure;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.fail;

import io.automq.provider.integration.common.client.KubernetesTokenClient;

import org.junit.jupiter.api.Test;

import java.util.Map;

class AzureCredentialsProviderTest {
    @Test
    void configuresWithInjectedClientWithoutCloudAccess() throws Exception {
        try (AzureCredentialsProvider provider = new TestAzureCredentialsProvider()) {
            Map<String, Object> configs =
                    Map.of(
                            "confluent.azure.multi.tenant.app.client.id",
                            "middleware-app-id",
                            "customer.azure.tenant.id",
                            "customer-tenant-id",
                            "k8s.namespace",
                            "connectors",
                            "k8s.service.account.name",
                            "azure-blob-storage-sink",
                            "resource.crn",
                            "crn://confluent.cloud/organization=org/environment=env/kafka=cluster",
                            "provider.integration.id",
                            "provider-integration-id");

            assertDoesNotThrow(() -> provider.configure(configs));
        }
    }

    private static final class TestAzureCredentialsProvider extends AzureCredentialsProvider {
        private TestAzureCredentialsProvider() {
            super(new OfflineKubernetesTokenClient());
        }
    }

    private static final class OfflineKubernetesTokenClient extends KubernetesTokenClient {
        @Override
        public void initializeK8sClient() {
            fail(
                    "Configuration with an injected client must not initialize a real Kubernetes"
                            + " client");
        }
    }
}

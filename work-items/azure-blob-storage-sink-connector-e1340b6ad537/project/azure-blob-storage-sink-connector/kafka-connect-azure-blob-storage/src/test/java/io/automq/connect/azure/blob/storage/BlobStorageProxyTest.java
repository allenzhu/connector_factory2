package io.automq.connect.azure.blob.storage;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.automq.connect.azure.blob.AzureBlobStorageSinkConnectorConfig;
import io.automq.connect.azure.storage.format.bytearray.ByteArrayFormat;

import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import java.net.URISyntaxException;
import java.util.Map;

class BlobStorageProxyTest {
    @Test
    void invalidProxyUrlPreservesUriFailure() {
        ConnectException exception =
            assertThrows(
                ConnectException.class,
                () -> BlobStorageProxy.configureProxy(new InvalidProxyConfig()));

        assertTrue(exception.getMessage().contains("http://["));
        assertInstanceOf(URISyntaxException.class, exception.getCause());
    }

    private static final class InvalidProxyConfig extends AzureBlobStorageSinkConnectorConfig {
        private InvalidProxyConfig() {
            super(
                Map.of(
                    "name", "proxy-test",
                    "topics", "proxy-test-topic",
                    "flush.size", "1",
                    ACCOUNT_NAME_CONFIG, "account",
                    ACCOUNT_KEY_CONFIG, "key",
                    "format.class", ByteArrayFormat.class.getName(),
                    "schema.compatibility", "NONE"));
        }

        @Override
        public String proxyUrl() {
            return "http://[";
        }
    }
}

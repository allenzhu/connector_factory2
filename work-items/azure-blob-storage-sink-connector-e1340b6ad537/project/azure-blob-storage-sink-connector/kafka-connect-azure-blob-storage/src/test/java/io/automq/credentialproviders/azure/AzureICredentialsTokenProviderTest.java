package io.automq.credentialproviders.azure;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import com.microsoft.azure.storage.blob.ICredentials;

import org.apache.kafka.common.Configurable;
import org.junit.jupiter.api.Test;

class AzureICredentialsTokenProviderTest {
    private static final String PROVIDER_CLASS_NAME =
            "io.automq.credentialproviders.azure.AzureICredentialsTokenProvider";

    @Test
    void loadsPublicNoArgProviderWithRequiredContracts() throws Exception {
        Class<?> providerClass = Class.forName(PROVIDER_CLASS_NAME);
        Object provider = providerClass.getConstructor().newInstance();

        assertInstanceOf(Configurable.class, provider);
        assertInstanceOf(ICredentials.class, provider);
    }
}

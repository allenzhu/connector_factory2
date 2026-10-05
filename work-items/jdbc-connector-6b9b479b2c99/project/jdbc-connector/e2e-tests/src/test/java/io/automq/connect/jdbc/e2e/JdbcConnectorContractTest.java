package io.automq.connect.jdbc.e2e;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import org.junit.jupiter.api.Test;

class JdbcConnectorContractTest {
    @Test
    void distributionContainsBothConnectorEntrypoints() throws IOException {
        Path zip = requireZip();
        try (ZipFile archive = new ZipFile(zip.toFile())) {
            String root = "jdbc-connector-10.9.9/";
            ZipEntry connectorJar = archive.getEntry(root + "lib/kafka-connect-jdbc-10.9.9.jar");
            assertTrue(connectorJar != null, "connector implementation must be present");
            String manifest = read(archive, root + "manifest.json");
            assertTrue(manifest.contains("\"sink\""));
            assertTrue(manifest.contains("\"source\""));
            assertTrue(manifest.contains("10.9.9"));
        }
    }

    @Test
    void zipPathIsStableAndAbsolute() {
        Path zip = requireZip();
        assertTrue(zip.isAbsolute());
        assertTrue(Files.isRegularFile(zip));
    }

    private static Path requireZip() {
        String value = System.getProperty("connector.plugin.zip");
        assertTrue(value != null && !value.isBlank(), "connector.plugin.zip is required");
        Path path = Path.of(value).toAbsolutePath();
        assertTrue(Files.isRegularFile(path), "connector.plugin.zip must exist");
        return path;
    }

    private static String read(ZipFile archive, String name) throws IOException {
        ZipEntry entry = archive.getEntry(name);
        assertTrue(entry != null, name + " must be present");
        return new String(archive.getInputStream(entry).readAllBytes(), StandardCharsets.UTF_8);
    }
}

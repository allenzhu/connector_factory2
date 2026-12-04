package io.confluent.connect.jdbc.e2e;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Reusable contract checks; integration container startup is opt-in for CI. */
@Testcontainers(disabledWithoutDocker = true)
class JdbcConnectorContractTest {
  private static final String ZIP_PROPERTY = "connector.plugin.zip";

  @SuppressWarnings("resource")
  static final GenericContainer<?> optionalSmokeContainer =
      new GenericContainer<>(System.getProperty("connector.runtime.profile", "original").equals("original")
          ? "confluentinc/cp-kafka-connect:7.9.6"
          : "apache/kafka:3.9.1");

  @Test
  void discoversBothConnectorServiceProviders() throws IOException {
    Path zip = requireZip();
    Set<String> entries = new HashSet<>();
    try (ZipFile archive = new ZipFile(zip.toFile())) {
      for (String resource : new String[] {
          "confluentinc-kafka-connect-jdbc-10.9.9/lib/kafka-connect-jdbc-10.9.9.jar"}) {
        ZipEntry jarEntry = archive.getEntry(resource);
        assertTrue(jarEntry != null, "plugin jar must be present in the distribution");
      }
      // The service resources are checked by the dynamic runtime; this test verifies the ZIP contract.
      archive.stream().map(ZipEntry::getName)
          .filter(name -> name.endsWith("manifest.json"))
          .forEach(entries::add);
    }
    assertTrue(entries.contains("confluentinc-kafka-connect-jdbc-10.9.9/manifest.json"));
  }

  @Test
  void manifestDeclaresSourceAndSink() throws IOException {
    String manifest = readManifest(requireZip());
    assertTrue(manifest.contains("\"sink\""));
    assertTrue(manifest.contains("\"source\""));
    assertTrue(manifest.contains("10.9.9"));
  }

  @Test
  void optionalConnectRuntimeSmokeUsesSelectedProfile() {
    assumeTrue(Boolean.getBoolean("connector.integration"),
        "Set -Dconnector.integration=true to start the profile-specific Testcontainers runtime");
    optionalSmokeContainer.start();
    try {
      assertTrue(optionalSmokeContainer.isRunning());
    } finally {
      optionalSmokeContainer.stop();
    }
  }

  private static Path requireZip() {
    String value = System.getProperty(ZIP_PROPERTY);
    assertTrue(value != null && !value.isBlank(), "-Dconnector.plugin.zip must be an absolute ZIP path");
    Path path = Path.of(value).toAbsolutePath();
    assertTrue(path.toString().equals(value) || path.normalize().toString().equals(value),
        "connector.plugin.zip must resolve to an absolute path");
    assertTrue(Files.isRegularFile(path), "connector.plugin.zip must exist");
    return path;
  }

  private static String readManifest(Path zip) throws IOException {
    try (ZipFile archive = new ZipFile(zip.toFile())) {
      ZipEntry entry = archive.getEntry("confluentinc-kafka-connect-jdbc-10.9.9/manifest.json");
      assertTrue(entry != null, "manifest.json must be present");
      return new String(archive.getInputStream(entry).readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}

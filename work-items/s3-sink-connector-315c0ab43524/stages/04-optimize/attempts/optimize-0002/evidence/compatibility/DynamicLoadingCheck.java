public class DynamicLoadingCheck {
    public static void main(String[] args) throws Exception {
        String expectedDistributionRoot = System.getProperty("expected.distribution.root");
        require(
                expectedDistributionRoot != null && !expectedDistributionRoot.isBlank(),
                "missing expected.distribution.root");

        Class<?> connectorClass = Class.forName("io.automq.connect.s3.S3SinkConnector");
        requireDistributionCodeSource(connectorClass, expectedDistributionRoot);
        Object connector = connectorClass.getDeclaredConstructor().newInstance();
        String version = (String) connectorClass.getMethod("version").invoke(connector);
        require("12.1.13".equals(version), "unexpected connector version: " + version);

        Class<?> taskClass = (Class<?>) connectorClass.getMethod("taskClass").invoke(connector);
        require(
                "io.automq.connect.s3.S3SinkTask".equals(taskClass.getName()),
                "unexpected task class: " + taskClass.getName());

        String[] required = {
            "io.automq.connect.s3.S3SinkTask",
            "io.automq.connect.s3.storage.S3Storage",
            "io.automq.connect.s3.format.bytearray.ByteArrayFormat",
            "io.automq.connect.s3.format.json.JsonFormat",
            "io.automq.connect.s3.format.avro.AvroFormat",
            "io.automq.connect.s3.format.parquet.ParquetFormat",
            "io.automq.connect.s3.format.bytearray.ByteArrayRecordWriterProvider",
            "io.automq.connect.storage.partitioner.DefaultPartitioner"
        };
        for (String className : required) {
            Class<?> loaded = Class.forName(className);
            requireDistributionCodeSource(loaded, expectedDistributionRoot);
            System.out.println("loaded=" + loaded.getName());
        }

        String[] removed = {
            "io.confluent.connect.s3.S3SinkConnector",
            "io.confluent.connect.s3.S3SinkTask",
            "io.confluent.connect.s3.storage.S3Storage"
        };
        for (String className : removed) {
            try {
                Class.forName(className);
                throw new AssertionError("legacy entrypoint loaded: " + className);
            } catch (ClassNotFoundException expected) {
                System.out.println("legacy-unload=" + className);
            }
        }

        System.out.println("connector=" + connectorClass.getName());
        System.out.println("version=" + version);
        System.out.println("taskClass=" + taskClass.getName());
        System.out.println("dynamic_loading=PASSED");
    }

    private static void requireDistributionCodeSource(Class<?> loaded, String expectedRoot)
            throws Exception {
        String canonicalRoot = java.nio.file.Path.of(expectedRoot).toRealPath().toString();
        String location =
                java.nio.file.Path.of(
                                loaded.getProtectionDomain().getCodeSource().getLocation().toURI())
                        .toRealPath()
                        .toString();
        require(
                location.startsWith(canonicalRoot + "/"),
                "class was not loaded from extracted distribution: " + loaded.getName() + " -> " + location);
        System.out.println("codeSource=" + loaded.getName() + " -> " + location);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}

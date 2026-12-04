import java.util.List;

public final class DynamicLoadingCheck {
    private DynamicLoadingCheck() {
    }

    public static void main(String[] args) throws Exception {
        List<String> loadOnly = List.of(
                "io.automq.connect.s3.format.bytearray.ByteArrayFormat",
                "io.automq.connect.s3.format.json.JsonFormat",
                "io.automq.connect.storage.partitioner.Partitioner"
        );
        for (String className : loadOnly) {
            Class<?> loaded = Class.forName(className);
            System.out.println("LOADED " + loaded.getName());
        }

        List<String> instantiate = List.of(
                "io.automq.connect.s3.source.S3SourceConnector",
                "io.automq.connect.s3.source.GenericS3SourceTask",
                "io.automq.connect.storage.tools.SchemaSourceConnector",
                "io.automq.connect.storage.tools.SchemaSourceTask"
        );
        for (String className : instantiate) {
            Object instance = Class.forName(className).getDeclaredConstructor().newInstance();
            System.out.println("INSTANTIATED " + instance.getClass().getName());
        }

        List<String> removed = List.of(
                "io.confluent.connect.s3.source.S3SourceConnector",
                "io.confluent.connect.s3.source.GenericS3SourceTask",
                "io.confluent.connect.storage.tools.SchemaSourceConnector",
                "io.confluent.connect.storage.tools.SchemaSourceTask"
        );
        for (String className : removed) {
            try {
                Class.forName(className);
                throw new AssertionError("Legacy entrypoint remains loadable: " + className);
            } catch (ClassNotFoundException expected) {
                System.out.println("ABSENT " + className);
            }
        }

        System.out.println("DYNAMIC_LOADING_CHECK_PASSED");
    }
}

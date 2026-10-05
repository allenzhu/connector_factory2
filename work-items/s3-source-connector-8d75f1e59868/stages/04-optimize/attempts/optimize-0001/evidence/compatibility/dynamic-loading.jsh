import java.util.List;

try {
    var loadOnly = List.of(
        "io.automq.connect.s3.format.bytearray.ByteArrayFormat",
        "io.automq.connect.s3.format.json.JsonFormat",
        "io.automq.connect.storage.partitioner.Partitioner"
    );
    for (var className : loadOnly) {
        var loaded = Class.forName(className);
        System.out.println("LOADED " + loaded.getName());
    }

    var instantiate = List.of(
        "io.automq.connect.s3.source.S3SourceConnector",
        "io.automq.connect.s3.source.GenericS3SourceTask",
        "io.automq.connect.storage.tools.SchemaSourceConnector",
        "io.automq.connect.storage.tools.SchemaSourceTask"
    );
    for (var className : instantiate) {
        var instance = Class.forName(className).getDeclaredConstructor().newInstance();
        System.out.println("INSTANTIATED " + instance.getClass().getName());
    }

    var removed = List.of(
        "io.confluent.connect.s3.source.S3SourceConnector",
        "io.confluent.connect.s3.source.GenericS3SourceTask",
        "io.confluent.connect.storage.tools.SchemaSourceConnector",
        "io.confluent.connect.storage.tools.SchemaSourceTask"
    );
    for (var className : removed) {
        try {
            Class.forName(className);
            throw new AssertionError("Legacy entrypoint remains loadable: " + className);
        } catch (ClassNotFoundException expected) {
            System.out.println("ABSENT " + className);
        }
    }

    System.out.println("DYNAMIC_LOADING_CHECK_PASSED");
    System.exit(0);
} catch (Throwable failure) {
    failure.printStackTrace();
    System.exit(1);
}

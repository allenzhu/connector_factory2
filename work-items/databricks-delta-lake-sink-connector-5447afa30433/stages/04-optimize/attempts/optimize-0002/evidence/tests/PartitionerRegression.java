import io.automq.connect.s3.shaded.S3SinkConnectorConfig;
import io.automq.connect.s3.shaded.S3SinkTask;
import io.automq.connect.s3.shaded.util.SchemaPartitioner;
import io.automq.connect.s3.shaded.util.TombstoneSupportedPartitioner;
import io.automq.connect.storage.partitioner.DefaultPartitioner;
import io.automq.connect.storage.partitioner.Partitioner;
import java.lang.reflect.InvocationTargetException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.sink.SinkRecord;

class PartitionerRegression {
    public static void main(String[] args) throws Throwable {
        Schema schema = SchemaBuilder.string().name("invoice").build();
        var record = new SinkRecord("invoices", 3, null, "key", schema, "value", 1);
        var tombstone = new SinkRecord("invoices", 3, null, "key", null, null, 2);

        var defaultPartitioner = partitioner(Map.of());
        equal("default partitioner remains undecorated", DefaultPartitioner.class,
                defaultPartitioner.getClass());
        equal("default Kafka partition path", "partition=3", defaultPartitioner.encodePartition(record));
        equal("default receives directory delimiter", "invoices/partition=3",
                defaultPartitioner.generatePartitionedPath("invoices", "partition=3"));

        var prefix = partitioner(Map.of("s3.schema.partition.affix.type", "PREFIX"));
        equal("schema prefix uses a wrapper", SchemaPartitioner.class, prefix.getClass());
        equal("schema prefix preserves Kafka partition", "schema_name=invoice/partition=3",
                prefix.encodePartition(record));
        var suffix = partitioner(Map.of("s3.schema.partition.affix.type", "SUFFIX"));
        equal("schema suffix preserves Kafka partition", "partition=3/schema_name=invoice",
                suffix.encodePartition(record));

        var tombstoneOnly = partitioner(Map.of("behavior.on.null.values", "write",
                "store.kafka.keys", "true", "tombstone.encoded.partition", "deleted"));
        equal("tombstone uses a wrapper", TombstoneSupportedPartitioner.class, tombstoneOnly.getClass());
        equal("configured tombstone partition", "deleted", tombstoneOnly.encodePartition(tombstone));
        equal("tombstone wrapper delegates non-null values", "partition=3",
                tombstoneOnly.encodePartition(record));

        var combined = partitioner(Map.of("behavior.on.null.values", "write",
                "store.kafka.keys", "true", "tombstone.encoded.partition", "deleted",
                "s3.schema.partition.affix.type", "PREFIX"));
        equal("tombstone wrapper is outermost", TombstoneSupportedPartitioner.class, combined.getClass());
        equal("combined decorators preserve tombstone path", "deleted", combined.encodePartition(tombstone));
        equal("combined decorators preserve schema prefix", "schema_name=invoice/partition=3",
                combined.encodePartition(record));
    }

    private static Partitioner<?> partitioner(Map<String, String> overrides) throws Throwable {
        Map<String, String> properties = new HashMap<>(Map.of(
                "s3.bucket.name", "partitioner-regression", "flush.size", "2", "directory.delim", "/",
                "format.class", "io.automq.connect.s3.shaded.format.parquet.ParquetFormat",
                "storage.class", "io.automq.connect.s3.shaded.storage.S3Storage"));
        properties.putAll(overrides);
        var configuration = new S3SinkConnectorConfig(properties);
        var method = S3SinkTask.class.getDeclaredMethod("newPartitioner", S3SinkConnectorConfig.class);
        method.setAccessible(true);
        try {
            return (Partitioner<?>) method.invoke(new S3SinkTask(), configuration);
        } catch (InvocationTargetException error) {
            throw error.getCause();
        }
    }

    private static void equal(String scenario, Object expected, Object actual) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionError(scenario + ": expected " + expected + ", got " + actual);
        }
        System.out.println("PASS " + scenario);
    }
}

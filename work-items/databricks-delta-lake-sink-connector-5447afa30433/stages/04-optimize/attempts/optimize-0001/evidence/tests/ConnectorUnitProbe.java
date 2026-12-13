import io.automq.connect.databricks.deltalake.DatabricksDeltaLakeSinkConnector;
import io.automq.connect.databricks.deltalake.DatabricksDeltaLakeSinkTask;
import io.automq.connect.databricks.deltalake.DatabricksDeltaLakeSinkTask.S3File;
import java.util.Map;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;

class ConnectorUnitProbe {
    public static void main(String[] args) {
        var connector = new DatabricksDeltaLakeSinkConnector();
        check("version", "1.1.0", connector.version());
        check("connector task class", DatabricksDeltaLakeSinkTask.class, connector.taskClass());

        var task = new DatabricksDeltaLakeSinkTask();
        check("required Kafka int mapped to Delta", "INT NOT NULL", task.convertFieldSchemaToTableSchema(Schema.INT32_SCHEMA));
        check("optional Kafka string mapped to Delta", "STRING", task.convertFieldSchemaToTableSchema(Schema.OPTIONAL_STRING_SCHEMA));
        check("Kafka decimal scale mapped to Delta", "DECIMAL(64, 3) NOT NULL", task.convertFieldSchemaToTableSchema(Decimal.schema(3)));
        check("S3 file ordering uses long end offsets", -1, new S3File("a", "topic", 0, 1).compareTo(new S3File("b", "topic", 0, 1L << 32)));

        var config = connector.config().validate(Map.of("delta.lake.host.name", "localhost", "delta.lake.http.path", "/bad-path"));
        for (String name : new String[] {"delta.lake.host.name", "delta.lake.http.path"}) {
            boolean rejected = config.stream().anyMatch(value -> value.name().equals(name) && !value.errorMessages().isEmpty());
            check("bad value rejected for " + name, true, rejected);
        }
    }

    private static void check(String description, Object expected, Object actual) {
        if (!expected.equals(actual)) {
            throw new AssertionError(description + " expected " + expected + " but got " + actual);
        }
        System.out.println("PASS " + description);
    }
}

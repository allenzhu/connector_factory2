import io.automq.connect.rabbitmq.sink.RabbitMQSinkConnector;
import io.automq.connect.rabbitmq.sink.RabbitMQSinkTask;
import org.apache.kafka.common.config.ConfigException;

var connectorClass = Class.forName("io.automq.connect.rabbitmq.sink.RabbitMQSinkConnector");
var taskClass = Class.forName("io.automq.connect.rabbitmq.sink.RabbitMQSinkTask");
var connector = (RabbitMQSinkConnector) connectorClass.getDeclaredConstructor().newInstance();
var task = (RabbitMQSinkTask) taskClass.getDeclaredConstructor().newInstance();

if (!"1.8.11".equals(connector.version())) {
    throw new AssertionError("Unexpected connector version: " + connector.version());
}
if (!"1.8.11".equals(task.version())) {
    throw new AssertionError("Unexpected task version: " + task.version());
}
if (!taskClass.equals(connector.taskClass())) {
    throw new AssertionError("Connector taskClass does not resolve to the migrated task");
}

var batchSizeKey = connector.config().configKeys().get("rabbitmq.publish.max.batch.size");
try {
    batchSizeKey.validator.ensureValid(batchSizeKey.name, 0);
    throw new AssertionError("Batch size zero was accepted");
} catch (ConfigException expected) {
    System.out.println("batch-size-zero=rejected");
}
batchSizeKey.validator.ensureValid(batchSizeKey.name, 1);

try {
    Class.forName("io.confluent.connect.rabbitmq.sink.RabbitMQSinkConnector");
    throw new AssertionError("Legacy Confluent connector entrypoint is present");
} catch (ClassNotFoundException expected) {
    System.out.println("legacy-entrypoint=absent");
}

System.out.println("connector=" + connectorClass.getName());
System.out.println("task=" + taskClass.getName());
System.out.println("version=" + connector.version());
System.out.println("dynamic-loading=passed");
/exit

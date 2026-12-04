import java.util.ServiceLoader;
import org.apache.kafka.connect.sink.SinkConnector;
import org.apache.kafka.connect.source.SourceConnector;
import io.automq.connect.jdbc.dialect.DatabaseDialectProvider;

var sinks = ServiceLoader.load(SinkConnector.class).stream().map(p -> p.type().getName()).sorted().toList();
var sources = ServiceLoader.load(SourceConnector.class).stream().map(p -> p.type().getName()).sorted().toList();
var dialects = ServiceLoader.load(DatabaseDialectProvider.class).stream().map(p -> p.type().getName()).sorted().toList();
System.out.println("SINKS=" + sinks);
System.out.println("SOURCES=" + sources);
System.out.println("DIALECT_PROVIDER_COUNT=" + dialects.size());
System.out.println("DIALECTS=" + dialects);
if (!sinks.contains("io.automq.connect.jdbc.JdbcSinkConnector")
    || !sources.contains("io.automq.connect.jdbc.JdbcSourceConnector")
    || dialects.isEmpty()) {
  throw new IllegalStateException("dynamic loading contract failed");
}
/exit

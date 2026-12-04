# Pinecone Sink Connector 1.1.1

Connector: `io.automq.connect.pinecone.PineconeSinkConnector`

Build the distribution with `mvn -B clean package -DskipTests`.

Run the migrated behavior baseline from `e2e-tests/` using `mvn -B verify -Dconnector.runtime.profile=rewritten -Dconnector.plugin.zip=/absolute/path/pinecone-sink-connector-1.1.1.zip -Dconnector.evidence.dir=/absolute/path/evidence`.

The runtime uses Apache Kafka and Kafka Connect 3.9.1. Pinecone gRPC and Azure embeddings fixtures use TLS and synthetic credentials. Records preserve the original mapping behavior, including metadata lists converted to strings, generated UUIDs, and FAIL/LOG/IGNORE error policies.

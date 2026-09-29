# AutoMQ Azure Blob Storage Sink Connector

This distribution contains the reconstructed Azure Blob Storage sink connector and
all runtime dependencies resolved by Maven. The connector is compatible with
Kafka Connect 3.9.1.

## Connector class

```text
io.automq.connect.azure.blob.AzureBlobStorageSinkConnector
```

## Minimal configuration

```properties
name=azure-blob-sink
connector.class=io.automq.connect.azure.blob.AzureBlobStorageSinkConnector
tasks.max=1
topics=events
flush.size=100
azblob.account.name=<account-name>
azblob.account.key=<account-key>
azblob.container.name=kafka-connect
format.class=io.automq.connect.azure.storage.format.json.JsonFormat
schema.compatibility=NONE
```

Set `store.url` when using an emulator or a non-default endpoint. See the
Azurite example in `etc/quickstart-azurite.properties`.

The `lib/` directory is intended to be supplied as one Connect plugin path
entry. Kafka and Kafka Connect themselves should be provided by the worker.

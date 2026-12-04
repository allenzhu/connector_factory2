package io.automq.connect.storage.tools;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class SchemaSourceTask extends SourceTask {
    private static final Logger log = LoggerFactory.getLogger(SchemaSourceTask.class);
    public static final String NAME_CONFIG = "name";
    public static final String ID_CONFIG = "id";
    public static final String TOPIC_CONFIG = "topic";
    public static final String NUM_MSGS_CONFIG = "num.messages";
    public static final String THROUGHPUT_CONFIG = "throughput";
    public static final String MULTIPLE_SCHEMA_CONFIG = "multiple.schema";
    public static final String PARTITION_COUNT_CONFIG = "partition.count";
    public static final String ENABLE_STDOUT_CONFIG = "enable.stdout";
    public static final String COMPLEX_KEYS_HEADERS = "complex.keys.headers";
    private static final String ID_FIELD = "id";
    private static final String SEQNO_FIELD = "seqno";
    private String name;
    private int id;
    private String topic;
    private Map<String, Integer> partition;
    private long startingSeqno;
    private long seqno;
    private long count;
    private long maxNumMsgs;
    private boolean multipleSchema;
    private int partitionCount;
    private boolean isOutputEnabled;
    private boolean complexKeysHeaders;
    private long intervalMs;
    private int intervalNanos;
    private static Schema valueSchema =
        SchemaBuilder.struct()
                     .version(Integer.valueOf(1))
                     .name("record")
                     .field("boolean", Schema.BOOLEAN_SCHEMA)
                     .field("int", Schema.INT32_SCHEMA)
                     .field("long", Schema.INT64_SCHEMA)
                     .field("float", Schema.FLOAT32_SCHEMA)
                     .field("double", Schema.FLOAT64_SCHEMA)
                     .field("partitioning", Schema.INT32_SCHEMA)
                     .field("id", Schema.INT32_SCHEMA)
                     .field("seqno", Schema.INT64_SCHEMA)
                     .build();
    private static Schema valueSchema2 =
        SchemaBuilder.struct()
                     .version(Integer.valueOf(2))
                     .name("record")
                     .field("boolean", Schema.BOOLEAN_SCHEMA)
                     .field("int", Schema.INT32_SCHEMA)
                     .field("long", Schema.INT64_SCHEMA)
                     .field("float", Schema.FLOAT32_SCHEMA)
                     .field("double", Schema.FLOAT64_SCHEMA)
                     .field("partitioning", Schema.INT32_SCHEMA)
                     .field("string", SchemaBuilder.string().defaultValue((Object) "abc").build())
                     .field("id", Schema.INT32_SCHEMA)
                     .field("seqno", Schema.INT64_SCHEMA)
                     .build();
    private static Schema simpleKeySchema = Schema.STRING_SCHEMA;
    private static Schema complexKeySchema =
        SchemaBuilder.struct()
                     .name("complexkeyschema")
                     .field("boolean", Schema.BOOLEAN_SCHEMA)
                     .field("long", Schema.INT64_SCHEMA)
                     .field("float", Schema.FLOAT32_SCHEMA)
                     .field("string", SchemaBuilder.string().defaultValue((Object) "key").build())
                     .build();

    private static Struct recordValue1(int id, int partitionVal, long seqno) {
        return new Struct(valueSchema)
                                      .put("boolean", (Object) true)
                                      .put("int", (Object) 12)
                                      .put("long", (Object) 12L)
                                      .put("float", (Object) Float.valueOf(12.2f))
                                      .put("double", (Object) 12.2)
                                      .put("partitioning", (Object) partitionVal)
                                      .put("id", (Object) id)
                                      .put(SEQNO_FIELD, (Object) seqno);
    }

    private static Struct recordValue2(int id, int partitionVal, long seqno) {
        return new Struct(valueSchema2)
                                       .put("boolean", (Object) true)
                                       .put("int", (Object) 12)
                                       .put("long", (Object) 12L)
                                       .put("float", (Object) Float.valueOf(12.2f))
                                       .put("double", (Object) 12.2)
                                       .put("partitioning", (Object) partitionVal)
                                       .put("string", (Object) "def")
                                       .put("id", (Object) id)
                                       .put(SEQNO_FIELD, (Object) seqno);
    }

    private static Struct complexRecordKeyValue() {
        return new Struct(complexKeySchema)
                                           .put("boolean", (Object) false)
                                           .put("long", (Object) 8L)
                                           .put("float", (Object) Float.valueOf(8.8f))
                                           .put("string", (Object) "complex-key-struct");
    }

    private static Iterable<Header> complexRecordHeaders() {
        return new ConnectHeaders()
                                   .addString("first-header-key", "first-header-value")
                                   .addLong("second-header-key", 8L)
                                   .addFloat("third-header-key", 6.5f);
    }

    public String version() {
        return new SchemaSourceConnector().version();
    }

    public void start(Map<String, String> props) {
        try {
            this.name = props.get(NAME_CONFIG);
            this.id = Integer.parseInt(props.get("id"));
            this.topic = props.get(TOPIC_CONFIG);
            this.maxNumMsgs = Long.parseLong(props.get(NUM_MSGS_CONFIG));
            this.multipleSchema = Boolean.parseBoolean(props.get(MULTIPLE_SCHEMA_CONFIG));
            this.complexKeysHeaders = Boolean.parseBoolean(props.get(COMPLEX_KEYS_HEADERS));
            this.partitionCount =
                Integer.parseInt(
                    props.containsKey(PARTITION_COUNT_CONFIG)
                        ? props.get(PARTITION_COUNT_CONFIG)
                        : "1");
            this.isOutputEnabled =
                Boolean.parseBoolean(
                    props.containsKey(ENABLE_STDOUT_CONFIG)
                        ? props.get(ENABLE_STDOUT_CONFIG)
                        : "true");
            String throughputStr = props.get(THROUGHPUT_CONFIG);
            if (throughputStr != null) {
                long throughput = Long.parseLong(throughputStr);
                long intervalTotalNanos = 1000000000L / throughput;
                this.intervalMs = intervalTotalNanos / 1000000L;
                this.intervalNanos = (int) (intervalTotalNanos % 1000000L);
            } else {
                this.intervalMs = 0L;
                this.intervalNanos = 0;
            }
        } catch (NumberFormatException e) {
            throw new ConnectException("Invalid SchemaSourceTask configuration", (Throwable) e);
        }
        this.partition = Collections.singletonMap("id", this.id);
        Map previousOffset = this.context.offsetStorageReader().offset(this.partition);
        this.seqno = previousOffset != null ? (Long) previousOffset.get(SEQNO_FIELD) + 1L : 0L;
        this.startingSeqno = this.seqno;
        this.count = 0L;
        log.info(
            "Started SchemaSourceTask {}-{} producing to topic {} resuming from seqno {}",
            new Object[]{this.name, this.id, this.topic, this.startingSeqno});
    }

    public List<SourceRecord> poll() throws InterruptedException {
        if (this.count < this.maxNumMsgs) {
            if (this.intervalMs > 0L || this.intervalNanos > 0) {
                SchemaSourceTask schemaSourceTask = this;
                synchronized (schemaSourceTask) {
                    ((Object) ((Object) this)).wait(this.intervalMs, this.intervalNanos);
                }
            }
            Map<String, Long> ccOffset = Collections.singletonMap(SEQNO_FIELD, this.seqno);
            int partitionVal = (int) (this.seqno % (long) this.partitionCount);
            Schema recordKeySchema = simpleKeySchema;
            Object recordKeyValue = "key";
            Iterable<Header> recordHeaders = null;
            if (this.complexKeysHeaders) {
                recordKeySchema = complexKeySchema;
                recordKeyValue = SchemaSourceTask.complexRecordKeyValue();
                recordHeaders = SchemaSourceTask.complexRecordHeaders();
            }
            SourceRecord srcRecord =
                !this.multipleSchema || this.count % 2L == 0L
                    ? new SourceRecord(
                    this.partition,
                    ccOffset,
                    this.topic,
                    Integer.valueOf(this.id),
                    recordKeySchema,
                    (Object) recordKeyValue,
                    valueSchema,
                    (Object)
                        SchemaSourceTask.recordValue1(
                            this.id, partitionVal, this.seqno),
                    null,
                    recordHeaders)
                    : new SourceRecord(
                    this.partition,
                    ccOffset,
                    this.topic,
                    Integer.valueOf(this.id),
                    recordKeySchema,
                    (Object) recordKeyValue,
                    valueSchema2,
                    (Object)
                        SchemaSourceTask.recordValue2(
                            this.id, partitionVal, this.seqno),
                    null,
                    recordHeaders);
            if (this.isOutputEnabled) {
                System.out.println("{\"task\": " + this.id + ", \"seqno\": " + this.seqno + "}");
            }
            List<SourceRecord> result = Arrays.asList(srcRecord);
            ++this.seqno;
            ++this.count;
            return result;
        }
        SchemaSourceTask schemaSourceTask = this;
        synchronized (schemaSourceTask) {
            ((Object) ((Object) this)).wait();
        }
        return new ArrayList<SourceRecord>();
    }

    public void stop() {
        SchemaSourceTask schemaSourceTask = this;
        synchronized (schemaSourceTask) {
            ((Object) ((Object) this)).notifyAll();
        }
    }
}

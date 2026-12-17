package io.automq.connect.aws.redshift.jdbc.source;

import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.QuoteMethod;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class OffsetProtocols {
    public static Map<String, String> sourcePartitionForProtocolV1(TableId tableId) {
        String fqn =
            ExpressionBuilder.create()
                .setValidateIdentifiers(false)
                .append(tableId, QuoteMethod.NEVER)
                .toString();
        Map<String, String> partitionForV1 = new HashMap<>();
        partitionForV1.put("table", fqn);
        partitionForV1.put("protocol", "1");
        return partitionForV1;
    }

    public static Map<String, String> sourcePartitionForProtocolV0(TableId tableId) {
        return Collections.singletonMap("table", tableId.tableName());
    }
}

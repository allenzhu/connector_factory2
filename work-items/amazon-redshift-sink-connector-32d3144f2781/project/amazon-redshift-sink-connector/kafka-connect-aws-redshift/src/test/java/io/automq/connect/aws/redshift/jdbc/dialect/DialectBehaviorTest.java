package io.automq.connect.aws.redshift.jdbc.dialect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.automq.connect.aws.redshift.jdbc.util.ExpressionBuilder;
import io.automq.connect.aws.redshift.jdbc.util.QuoteMethod;
import io.automq.connect.aws.redshift.jdbc.util.TableId;

import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;

import java.util.UUID;

class DialectBehaviorTest {
    @Test
    void rendersQualifiedTableNamesUnderBothQuotePolicies() {
        var table = new TableId(null, "public", "events");
        assertEquals("\"public\".\"events\"", new ExpressionBuilder().append(table, QuoteMethod.ALWAYS).toString());
        assertEquals("public.events", new ExpressionBuilder().append(table, QuoteMethod.NEVER).toString());
    }

    @Test
    void keepsConnectionParametersOutOfDiagnosticStrings() {
        String marker = UUID.randomUUID().toString();
        var info = DatabaseDialects.extractJdbcUrlInfo("jdbc:redshift://example.invalid/db?token=" + marker);
        assertEquals("redshift", info.subprotocol());
        assertFalse(info.toString().contains(marker));
        var failure = assertThrows(ConnectException.class, () -> DatabaseDialects.extractJdbcUrlInfo(marker));
        assertFalse(failure.toString().contains(marker));
    }
}

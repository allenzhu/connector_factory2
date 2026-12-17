package io.automq.connect.aws.redshift.validation;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.automq.connect.aws.redshift.RedshiftSinkConnectorConfig;

import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.Map;

class RedshiftConfigValidationTest {
    private final RedshiftConfigValidation validation =
        new RedshiftConfigValidation(RedshiftSinkConnectorConfig.config(), Map.of());

    @Test
    void reportsUnclassifiedJdbcFailuresAgainstTheEndpoint() {
        validation.recordConnectionFailure(new SQLException("connection failed", "08001", 7));
        assertFalse(validation.isValid("aws.redshift.domain"));
        assertTrue(validation.isValid("aws.redshift.password"));
    }

    @Test
    void preservesTheCredentialErrorMapping() {
        validation.recordConnectionFailure(new SQLException("authentication failed", "28000"));
        assertFalse(validation.isValid("aws.redshift.user"));
        assertFalse(validation.isValid("aws.redshift.password"));
        assertTrue(validation.isValid("aws.redshift.domain"));
    }
}

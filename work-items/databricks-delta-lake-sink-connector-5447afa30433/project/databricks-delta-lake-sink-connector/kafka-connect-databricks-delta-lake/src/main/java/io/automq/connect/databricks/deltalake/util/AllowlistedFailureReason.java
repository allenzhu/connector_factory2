package io.automq.connect.databricks.deltalake.util;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class AllowlistedFailureReason {
    private static final String COMMUNICATION_LINK_FAILURE =
            "Communication link failure. Failed to connect to server";
    private static final Pattern LINK_FAILURE =
            Pattern.compile(
                    "(?:Communication link failure|Connection failure while using th"
                            + "e OSS Databricks JDBC driver)\\. Failed to connect to server|Err"
                            + "or while receiving response from Thrift server|Lost connection "
                            + "to server while polling statement");
    private static final Pattern HTTP_RESPONSE_CODE =
            Pattern.compile(
                    "(?:HTTP Response code|Retry failure\\. HTTP response code|HTTP r"
                            + "equest failed by code): (400|401|403|404|407|408|429|500|502|50"
                            + "3|504)(?!\\d)");
    private static final String HOSTNAME_NOT_RESOLVED =
            "Hostname cannot be resolved through DnsResolver com.simba.spark"
                    + ".jdbc.rpc.InternalDnsResolver";
    private static final String CONNECTION_TIMEOUT = "Connection timeout expired";
    private static final String UNAUTHORIZED_ACCESS =
            "Caused by: com.databricks.sql.managedcatalog.acl.UnauthorizedAc" + "cessException: ";
    private static final String NO_USE_CATALOG =
            "PERMISSION_DENIED: User does not have USE CATALOG on Catalog '";
    private static final String NO_READ_FILES_ON =
            "PERMISSION_DENIED: User does not have READ FILES on External Lo" + "cation on ";
    private static final String NO_READ_FILES =
            "PERMISSION_DENIED: User does not have READ FILES on External Lo" + "cation '";
    private static final String REDACTED = "REDACTED";
    private static final Map<String, String> REASON_BY_DRIVER_PHRASE =
            new LinkedHashMap<String, String>();

    private AllowlistedFailureReason() {
    }

    public static String of(Throwable failure) {
        Matcher httpCode;
        StringBuilder driverText = new StringBuilder();
        Set seen = Collections.newSetFromMap(new IdentityHashMap());
        for (Throwable t = failure; t != null && seen.add(t); t = t.getCause()) {
            if (t.getMessage() == null) continue;
            driverText.append(t.getMessage()).append('\n');
        }
        ArrayList<String> reasons = new ArrayList<String>();
        if (LINK_FAILURE.matcher(driverText).find()) {
            reasons.add(AllowlistedFailureReason.sentence(COMMUNICATION_LINK_FAILURE));
        }
        if ((httpCode = HTTP_RESPONSE_CODE.matcher(driverText)).find()) {
            reasons.add(
                    AllowlistedFailureReason.sentence(
                            "Reason: HTTP Response code: " + httpCode.group(1)));
        }
        for (Map.Entry<String, String> entry : REASON_BY_DRIVER_PHRASE.entrySet()) {
            if (driverText.indexOf(entry.getKey()) < 0
                    || AllowlistedFailureReason.covered(reasons, entry.getValue())) continue;
            reasons.add(AllowlistedFailureReason.sentence(entry.getValue()));
        }
        return reasons.isEmpty() ? "" : " " + String.join((CharSequence) " ", reasons);
    }

    private static boolean covered(List<String> reasons, String reason) {
        for (String existing : reasons) {
            if (!existing.contains(reason)) continue;
            return true;
        }
        return false;
    }

    private static void allow(String phrase) {
        REASON_BY_DRIVER_PHRASE.put(phrase, phrase);
    }

    private static String sentence(String reason) {
        return reason.endsWith(".") || reason.endsWith(";") ? reason : reason + ".";
    }

    static {
        AllowlistedFailureReason.allow("RESOURCE_DOES_NOT_EXIST: No cluster found matching");
        AllowlistedFailureReason.allow(CONNECTION_TIMEOUT);
        REASON_BY_DRIVER_PHRASE.put(
                "com.databricks.internal.apache.http.conn.ConnectTimeoutExceptio" + "n: Connect to",
                CONNECTION_TIMEOUT);
        REASON_BY_DRIVER_PHRASE.put(
                "cannot be resolved through DnsResolver com.simba.spark.jdbc.rpc"
                        + ".InternalDnsResolver",
                HOSTNAME_NOT_RESOLVED);
        REASON_BY_DRIVER_PHRASE.put(
                "Error Message: [java.net.UnknownHostException:", HOSTNAME_NOT_RESOLVED);
        AllowlistedFailureReason.allow("Failed to merge incompatible data types");
        AllowlistedFailureReason.allow("Possibly unquoted identifier");
        AllowlistedFailureReason.allow("Invalid field schema option provided");
        AllowlistedFailureReason.allow("must be a Delta table");
        AllowlistedFailureReason.allow(
                "A schema mismatch detected when writing to the Delta table");
        AllowlistedFailureReason.allow("The specified schema does not match the existing schema");
        AllowlistedFailureReason.allow("spark_catalog requires a single-part namespace, but got");
        AllowlistedFailureReason.allow(
                "org.apache.spark.sql.catalyst.analysis.NoSuchDatabaseException");
        AllowlistedFailureReason.allow(
                "org.apache.spark.sql.AnalysisException: Path does not exist: s3");
        AllowlistedFailureReason.allow(
                "Cannot invoke \"org.apache.kafka.connect.data.Schema.fields()\" b"
                        + "ecause \"schema\" is null");
        AllowlistedFailureReason.allow("INVALID_IDENTIFIER");
        AllowlistedFailureReason.allow(
                "PERMISSION_DENIED: Access denied. Cause: 403 Forbidden error fr"
                        + "om cloud storage provider.");
        AllowlistedFailureReason.allow(
                "com.amazonaws.services.s3.model.AmazonS3Exception: Access Denie"
                        + "d (Service: Amazon S3; Status Code: 403; Error Code: AccessDeni"
                        + "ed;");
        AllowlistedFailureReason.allow("Status Code: 403; Error Code: AccessDenied;");
        AllowlistedFailureReason.allow(
                "Service: Amazon S3; Status Code: 403; Error Code: 403 Forbidden");
        AllowlistedFailureReason.allow("User does not have permission SELECT on any file");
        AllowlistedFailureReason.allow("Unity Catalog is not enabled on this cluster");
        AllowlistedFailureReason.allow("Table doesn't exist. Create an empty Delta table first");
        AllowlistedFailureReason.allow(
                "A schema mismatch was detected while copying into the Delta table");
        AllowlistedFailureReason.allow(
                "Error running query: [DELTA_PARTITION_COLUMN_NOT_FOUND] com.dat"
                        + "abricks.sql.transaction.tahoe.DeltaAnalysisException: [DELTA_PA"
                        + "RTITION_COLUMN_NOT_FOUND] Partition column not found in schema");
        REASON_BY_DRIVER_PHRASE.put(
                NO_USE_CATALOG,
                "Caused by: com.databricks.sql.managedcatalog.acl.UnauthorizedAc"
                        + "cessException: PERMISSION_DENIED: User does not have USE CATALO"
                        + "G on Catalog 'REDACTED'");
        REASON_BY_DRIVER_PHRASE.put(
                NO_READ_FILES_ON,
                "Caused by: com.databricks.sql.managedcatalog.acl.UnauthorizedAc"
                        + "cessException: PERMISSION_DENIED: User does not have READ FILES"
                        + " on External Location on REDACTED");
        REASON_BY_DRIVER_PHRASE.put(
                NO_READ_FILES,
                "Caused by: com.databricks.sql.managedcatalog.acl.UnauthorizedAc"
                        + "cessException: PERMISSION_DENIED: User does not have READ FILES"
                        + " on External Location 'REDACTED'");
    }
}

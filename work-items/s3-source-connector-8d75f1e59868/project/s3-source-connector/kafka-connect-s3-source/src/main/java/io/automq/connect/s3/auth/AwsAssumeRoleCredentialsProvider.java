package io.automq.connect.s3.auth;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.Configurable;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;

import java.util.Map;

public class AwsAssumeRoleCredentialsProvider implements AwsCredentialsProvider, Configurable {
    public static final String ROLE_EXTERNAL_ID_CONFIG = "sts.role.external.id";
    public static final String ROLE_ARN_CONFIG = "sts.role.arn";
    public static final String ROLE_SESSION_NAME_CONFIG = "sts.role.session.name";
    public static final String REGION_CONFIG = "sts.region";
    private static final String REGION_PROVIDER_DOC_URL =
        "https://docs.aws.amazon.com/sdk-for-java/v1/developer-guide/"
            + "java-dg-region-selection.html#automatically-determine-the-aws-region-from-the-environment";
    private static final String STS_REGION_DEFAULT = "";
    private static final Logger log =
        LoggerFactory.getLogger(AwsAssumeRoleCredentialsProvider.class);
    private static final ConfigDef STS_CONFIG_DEF =
        new ConfigDef()
                       .define(
                           "sts.role.external.id",
                           ConfigDef.Type.STRING,
                           ConfigDef.Importance.MEDIUM,
                           "The role external ID used when retrieving session credentials under an"
                               + " assumed role.")
                       .define(
                           "sts.role.arn",
                           ConfigDef.Type.STRING,
                           ConfigDef.Importance.HIGH,
                           "Role ARN to use when starting a session.")
                       .define(
                           "sts.role.session.name",
                           ConfigDef.Type.STRING,
                           ConfigDef.Importance.HIGH,
                           "Role session name to use when starting a session")
                       .define(
                           "sts.region",
                           ConfigDef.Type.STRING,
                           (Object) "",
                           ConfigDef.Importance.MEDIUM,
                           "Region to use when setting up STS client. By default, connector would"
                               + " use the default region provider chain (refer "
                               + REGION_PROVIDER_DOC_URL
                               + "). This config can be used to directly set the region when"
                               + " connecting to STS.");
    private String roleArn;
    private String roleExternalId;
    private String roleSessionName;
    private String region;
    private AwsBasicCredentials basicCredentials;
    private StsAssumeRoleCredentialsProvider stsCredentialProvider;

    public void configure(Map<String, ?> configs) {
        AbstractConfig config = new AbstractConfig(STS_CONFIG_DEF, configs);
        this.roleArn = config.getString(ROLE_ARN_CONFIG);
        this.roleExternalId = config.getString(ROLE_EXTERNAL_ID_CONFIG);
        this.roleSessionName = config.getString(ROLE_SESSION_NAME_CONFIG);
        this.region = config.getString(REGION_CONFIG);
        String accessKeyId = (String) configs.get("aws.access.key.id");
        String secretKey = (String) configs.get("aws.secret.access.key");
        AssumeRoleRequest assumeRoleRequest =
            AssumeRoleRequest.builder()
                             .roleArn(this.roleArn)
                             .roleSessionName(this.roleSessionName)
                             .externalId(this.roleExternalId)
                             .build();
        if (StringUtils.isNotBlank(accessKeyId) && StringUtils.isNotBlank(secretKey)) {
            this.basicCredentials = AwsBasicCredentials.create(accessKeyId, secretKey);
            StsClientBuilder stsClientBuilder =
                StsClient.builder()
                         .credentialsProvider(StaticCredentialsProvider.create(this.basicCredentials));
            if (StringUtils.isNotBlank(this.region)) {
                log.info(
                    "Configuring sts client region from config 'sts.region' to {}",
                    this.region);
                stsClientBuilder.region(Region.of(this.region));
            }
            this.stsCredentialProvider =
                StsAssumeRoleCredentialsProvider.builder()
                                                .stsClient(stsClientBuilder.build())
                                                .refreshRequest(assumeRoleRequest)
                                                .build();
        } else {
            this.basicCredentials = null;
            this.stsCredentialProvider =
                StsAssumeRoleCredentialsProvider.builder()
                                                .stsClient(StsClient.create())
                                                .refreshRequest(assumeRoleRequest)
                                                .build();
        }
    }

    public AwsCredentials resolveCredentials() {
        return this.stsCredentialProvider.resolveCredentials();
    }

    public static AwsAssumeRoleCredentialsProvider create() {
        return new AwsAssumeRoleCredentialsProvider();
    }
}

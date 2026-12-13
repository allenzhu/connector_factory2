package io.automq.connect.s3.shaded.auth;

import com.amazonaws.auth.AWSCredentials;
import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.auth.STSAssumeRoleSessionCredentialsProvider;
import com.amazonaws.services.securitytoken.AWSSecurityTokenService;
import com.amazonaws.services.securitytoken.AWSSecurityTokenServiceClientBuilder;
import io.automq.connect.storage.common.util.StringUtils;
import java.util.Map;
import org.apache.kafka.common.Configurable;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AwsAssumeRoleCredentialsProvider implements AWSCredentialsProvider, Configurable {
    public static final String ROLE_EXTERNAL_ID_CONFIG = "sts.role.external.id";
    public static final String ROLE_ARN_CONFIG = "sts.role.arn";
    public static final String ROLE_SESSION_NAME_CONFIG = "sts.role.session.name";
    public static final String REGION_CONFIG = "sts.region";
    private static String REGION_PROVIDER_DOC_URL =
            "https://docs.aws.amazon.com/sdk-for-java/v1/developer-guide/java-dg-region-"
                    + "selection.html#automatically-determine-the-aws-region-from-the-environment";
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
                            "",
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
    private BasicAWSCredentials basicCredentials;
    private STSAssumeRoleSessionCredentialsProvider stsCredentialProvider;

    @Override
    public void configure(Map<String, ?> configs) {
        AbstractConfig config = new AbstractConfig(STS_CONFIG_DEF, configs);
        this.roleArn = config.getString(ROLE_ARN_CONFIG);
        this.roleExternalId = config.getString(ROLE_EXTERNAL_ID_CONFIG);
        this.roleSessionName = config.getString(ROLE_SESSION_NAME_CONFIG);
        this.region = config.getString(REGION_CONFIG);
        String accessKeyId = (String) configs.get("aws.access.key.id");
        String secretKey = (String) configs.get("aws.secret.access.key");
        if (StringUtils.isNotBlank(accessKeyId) && StringUtils.isNotBlank(secretKey)) {
            this.basicCredentials = new BasicAWSCredentials(accessKeyId, secretKey);
            AWSSecurityTokenServiceClientBuilder stsClientBuilder =
                    (AWSSecurityTokenServiceClientBuilder)
                            AWSSecurityTokenServiceClientBuilder.standard()
                                    .withCredentials(
                                            new AWSStaticCredentialsProvider(
                                                    this.basicCredentials));
            if (StringUtils.isNotBlank(this.region)) {
                log.info(
                        "Configuring sts client region from config 'sts.region' to {}",
                        (Object) this.region);
                stsClientBuilder.withRegion(this.region);
            }
            this.stsCredentialProvider =
                    new STSAssumeRoleSessionCredentialsProvider.Builder(
                            this.roleArn, this.roleSessionName)
                            .withStsClient((AWSSecurityTokenService) stsClientBuilder.build())
                            .withExternalId(this.roleExternalId)
                            .build();
        } else {
            this.basicCredentials = null;
            this.stsCredentialProvider =
                    new STSAssumeRoleSessionCredentialsProvider.Builder(
                            this.roleArn, this.roleSessionName)
                            .withStsClient(AWSSecurityTokenServiceClientBuilder.defaultClient())
                            .withExternalId(this.roleExternalId)
                            .build();
        }
    }

    @Override
    public AWSCredentials getCredentials() {
        return this.stsCredentialProvider.getCredentials();
    }

    @Override
    public void refresh() {
        if (this.stsCredentialProvider != null) {
            this.stsCredentialProvider.refresh();
        }
    }
}

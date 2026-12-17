package io.automq.connect.aws.redshift;

import io.automq.connect.aws.redshift.jdbc.sink.JdbcSinkTask;
import io.automq.connect.utils.Version;

import java.util.Map;

public class RedshiftSinkTask extends JdbcSinkTask {

    @Override
    public void start(Map<String, String> props) {
        RedshiftSinkConnectorConfig config = new RedshiftSinkConnectorConfig(props);
        super.start(config.getJdbcConfig());
    }

    @Override
    public String version() {
        return Version.forClass(this.getClass());
    }
}

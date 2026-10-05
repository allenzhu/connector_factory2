package io.automq.connect.storage.tools;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class SchemaSourceConnector extends SourceConnector {
    private Map<String, String> config;

    public String version() {
        return AppInfoParser.getVersion();
    }

    public void start(Map<String, String> props) {
        this.config = props;
    }

    public Class<? extends Task> taskClass() {
        return SchemaSourceTask.class;
    }

    public List<Map<String, String>> taskConfigs(int maxTasks) {
        ArrayList<Map<String, String>> configs = new ArrayList<Map<String, String>>();
        Integer i = 0;
        while (i < maxTasks) {
            HashMap<String, String> props = new HashMap<String, String>(this.config);
            props.put("id", i.toString());
            configs.add(props);
            Integer n = i;
            Integer n2 = i = Integer.valueOf(i + 1);
        }
        return configs;
    }

    public void stop() {
    }

    public ConfigDef config() {
        return new ConfigDef();
    }
}

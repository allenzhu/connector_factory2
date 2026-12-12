package io.automq.connect.databricks.deltalake.e2e;

import java.util.Comparator;
import java.util.List;
import javax.management.ObjectName;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;

public final class JmxNames {
    private JmxNames() {
    }

    public static void main(String[] args) throws Exception {
        var url = new JMXServiceURL("service:jmx:rmi:///jndi/rmi://127.0.0.1:9999/jmxrmi");
        try (var client = JMXConnectorFactory.connect(url)) {
            var server = client.getMBeanServerConnection();
            var names =
                    server.queryNames(null, null).stream()
                            .sorted(Comparator.comparing(ObjectName::getCanonicalName));
            for (ObjectName name : names.toList()) {
                var attributes = server.getMBeanInfo(name).getAttributes();
                List<String> attributeNames =
                        java.util.Arrays.stream(attributes)
                                .map(attribute -> attribute.getName())
                                .sorted()
                                .toList();
                System.out.println(
                        name.getCanonicalName() + " " + String.join(",", attributeNames));
            }
        }
    }
}

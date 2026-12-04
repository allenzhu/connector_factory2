package io.automq.connectorfactory.e2e;

import java.util.TreeSet;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;

public final class JmxProbe {
    private JmxProbe() {}

    public static void main(String[] args) throws Exception {
        var url = new JMXServiceURL("service:jmx:rmi:///jndi/rmi://127.0.0.1:9999/jmxrmi");
        try (var jmx = JMXConnectorFactory.connect(url)) {
            var server = jmx.getMBeanServerConnection();
            for (var name : new TreeSet<>(server.queryNames(null, null))) {
                System.out.println(name);
                if (name.getDomain().equals("kafka.connect")
                        && "sink-task-metrics".equals(name.getKeyProperty("type"))) {
                    for (var attribute : server.getMBeanInfo(name).getAttributes()) {
                        if (attribute.isReadable()) {
                            System.out.println(
                                    "  "
                                            + attribute.getName()
                                            + "="
                                            + server.getAttribute(name, attribute.getName()));
                        }
                    }
                }
            }
        }
    }
}

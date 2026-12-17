package fixture;

import java.util.TreeSet;

import javax.management.ObjectName;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;

public final class MBeanSnapshot {
    public static void main(String[] args) throws Exception {
        var url = new JMXServiceURL("service:jmx:rmi:///jndi/rmi://127.0.0.1:9999/jmxrmi");
        try (var client = JMXConnectorFactory.connect(url)) {
            var connection = client.getMBeanServerConnection();
            for (ObjectName name : new TreeSet<>(connection.queryNames(null, null))) {
                System.out.println(name);
                var domain = name.getDomain();
                if (domain.startsWith("java.") || domain.startsWith("com.sun.")) {
                    continue;
                }
                for (var attr : connection.getMBeanInfo(name).getAttributes()) {
                    String key = attr.getName();
                    if (attr.isReadable()
                        && key.matches(
                            "sink-record-.*|offset-commit-.*|records-lag-max|put-batch-.*|total-retries")) {
                        System.out.println("    " + key + "=" + connection.getAttribute(name, key));
                    } else {
                        System.out.println("    " + key);
                    }
                }
            }
        }
    }
}

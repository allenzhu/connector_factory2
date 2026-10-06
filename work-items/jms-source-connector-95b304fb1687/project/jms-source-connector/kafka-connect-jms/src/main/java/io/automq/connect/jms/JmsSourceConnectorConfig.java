package io.automq.connect.jms;

import io.automq.connect.jms.core.source.BaseJmsSourceConnectorConfig;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Hashtable;
import java.util.Map;
import java.util.Set;

import javax.naming.Context;
import javax.naming.InitialContext;
import javax.naming.NamingException;

public class JmsSourceConnectorConfig extends BaseJmsSourceConnectorConfig {
    private static final Logger LOG = LoggerFactory.getLogger(JmsSourceConnectorConfig.class);
    public static final String PROVIDER_URL_CONFIG = "java.naming.provider.url";
    private static final String PROVIDER_URL_DOC = "The url to connect to.";
    private static final String PROVIDER_URL_DISPLAY = "Provider URL";
    public static final String INITIAL_CONTEXT_FACTORY_CLASS_CONFIG = "java.naming.factory.initial";
    protected static final String INITIAL_CONTEXT_FACTORY_CLASS_DOC =
            "The initial context for the JMS Provider See `Context.INITIAL_CONTEXT_FACTORY"
                    + " <https://docs.oracle.com/javase/7/docs/api/javax/naming/Context.html#INITIAL_CONTEXT_FACTORY>`_"
                    + " for more details.";
    public static final String INITIAL_CONTEXT_FACTORY_CLASS_DISPLAY =
            "InitialContextFactory Class";
    public static final String CONNECTION_FACTORY_NAME_CONFIG = "connection.factory.name";
    protected static final String CONNECTION_FACTORY_DEFAULT = "ConnectionFactory";
    protected static final String CONNECTION_FACTORY_NAME_DOC =
            "The name that is passed to the `Context.lookup"
                    + " <https://docs.oracle.com/javase/7/docs/api/javax/naming/Context.html"
                    + "#lookup(java.lang.String)>`_"
                    + " of the InitialContext specified in ``java.naming.factory.initial``. This should"
                    + " return the `ConnectionFactory"
                    + " <http://docs.oracle.com/javaee/6/api/javax/jms/ConnectionFactory.html>`_ for"
                    + " the JMS provider.";
    protected static final String CONNECTION_FACTORY_DISPLAY = "ConnectionFactory Name";
    private static final Set<String> skip =
            Collections.unmodifiableSet(
                    new HashSet<String>(
                            Arrays.asList("connector.class", "task.class", "tasks.max", "name")));
    public final String initialContextFactoryClass = this.getString("java.naming.factory.initial");
    public final String providerUrl = this.getString("java.naming.provider.url");
    public final String connectionFactoryName = this.getString("connection.factory.name");

    public static ConfigDef newConfigDef() {
        int orderInGroup = 0;
        ConfigDef configDef = new ConfigDef();
        configDef.define(
                PROVIDER_URL_CONFIG,
                ConfigDef.Type.STRING,
                ConfigDef.Importance.HIGH,
                PROVIDER_URL_DOC,
                "JMS Connection",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                PROVIDER_URL_DISPLAY);
        configDef.define(
                INITIAL_CONTEXT_FACTORY_CLASS_CONFIG,
                ConfigDef.Type.STRING,
                ConfigDef.Importance.HIGH,
                INITIAL_CONTEXT_FACTORY_CLASS_DOC,
                "JMS Connection",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                INITIAL_CONTEXT_FACTORY_CLASS_DISPLAY);
        configDef.define(
                CONNECTION_FACTORY_NAME_CONFIG,
                ConfigDef.Type.STRING,
                (Object) CONNECTION_FACTORY_DEFAULT,
                ConfigDef.Importance.HIGH,
                CONNECTION_FACTORY_NAME_DOC,
                "JMS Connection",
                ++orderInGroup,
                ConfigDef.Width.LONG,
                CONNECTION_FACTORY_DISPLAY);
        BaseJmsSourceConnectorConfig.addCredentialsConfigs(
                (ConfigDef) configDef, (String) "JMS Connection");
        BaseJmsSourceConnectorConfig.addJmsTopicConfigs(
                (ConfigDef) configDef, (String) "JMS Session");
        BaseJmsSourceConnectorConfig.addSessionConfigs(
                (ConfigDef) configDef, (String) "JMS Session");
        BaseJmsSourceConnectorConfig.addKafkaConfigs((ConfigDef) configDef, (String) "Kafka");
        return configDef;
    }

    public JmsSourceConnectorConfig(Map<String, String> parsedConfig) {
        super(JmsSourceConnectorConfig.newConfigDef(), parsedConfig);
    }

    public Context initialContext() {
        Hashtable<String, Object> settings = new Hashtable<>();
        Map<String, String> originals = this.originalsStrings();
        for (String key : this.unused()) {
            if (skip.contains(key)) continue;
            LOG.info(
                    "initialContext() - Copying '{}' to settings for InitialContext.",
                    (Object) key);
            Object value = originals.get(key);
            settings.put(key, value);
        }
        LOG.trace(
                "initialContext() - Setting '{}' to '{}'",
                (Object) INITIAL_CONTEXT_FACTORY_CLASS_CONFIG,
                (Object) this.initialContextFactoryClass);
        settings.put(INITIAL_CONTEXT_FACTORY_CLASS_CONFIG, this.initialContextFactoryClass);
        settings.put(PROVIDER_URL_CONFIG, this.providerUrl);
        try {
            return new InitialContext(settings);
        } catch (NamingException ex) {
            throw new ConnectException(
                    "Exception thrown while creating InitialContext", (Throwable) ex);
        }
    }

    protected String username() {
        return super.username();
    }

    protected String password() {
        return super.password();
    }

    public static void main(String[] args) {
        System.out.println(JmsSourceConnectorConfig.newConfigDef().toEnrichedRst());
    }
}

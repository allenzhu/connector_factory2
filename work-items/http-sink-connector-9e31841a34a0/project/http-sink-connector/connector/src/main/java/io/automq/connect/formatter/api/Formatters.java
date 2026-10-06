package io.automq.connect.formatter.api;

import io.automq.connect.utils.ConfigKeys;
import io.automq.connect.utils.Strings;
import io.automq.connect.utils.recommenders.Recommenders;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public class Formatters {
    private static final Logger LOG = LoggerFactory.getLogger(Formatters.class);
    private static final Map<String, FormatterProvider> REGISTRY =
            new ConcurrentSkipListMap<String, FormatterProvider>();
    private static final Map<String, String> ALIASES = new ConcurrentSkipListMap<String, String>();
    protected static final String DEFAULT_GROUP_NAME = "Formatter";

    private static void loadAllFormatters() {
        LOG.debug(
                "Searching for and loading all record FormatterProvider implementations on the"
                        + " classpath");
        AtomicInteger count = new AtomicInteger();
        AccessController.doPrivileged(
                (PrivilegedAction<Void>)
                        () -> {
                            ServiceLoader<FormatterProvider> loadedFormatters =
                                    ServiceLoader.load(
                                            FormatterProvider.class,
                                            FormatterProvider.class.getClassLoader());
                            Iterator<FormatterProvider> formatterIterator =
                                    loadedFormatters.iterator();
                            try {
                                while (formatterIterator.hasNext()) {
                                    try {
                                        FormatterProvider provider = formatterIterator.next();
                                        Class.forName(provider.formatterClass().getName());
                                        REGISTRY.put(provider.name(), provider);
                                        count.incrementAndGet();
                                        LOG.debug(
                                                "Found FormatterProvider '{}' {}",
                                                (Object) provider.name(),
                                                (Object) provider.formatterClass().getName());
                                    } catch (Throwable t) {
                                        LOG.warn(
                                                "Skipping FormatterProvider provider after error"
                                                        + " while loading. This often means the"
                                                        + " formatter implementation was missing some"
                                                        + " of its dependencies, or the"
                                                        + " FormatterProvider implementation was"
                                                        + " improperly defined.",
                                                t);
                                    }
                                }
                            } catch (Throwable t) {
                                LOG.error(
                                        "Error loading formatter providers. This will likely hinder"
                                                + " the functionality of the connector.",
                                        t);
                            }
                            return null;
                        });
        LOG.debug("Registered {} formatter providers", (Object) count.get());
    }

    public static void registerAlias(
            Class<? extends FormatterProvider> providerClass, String... aliases) {
        FormatterProvider provider = Formatters.findRegistered(providerClass);
        if (provider == null) {
            try {
                provider = providerClass.newInstance();
            } catch (IllegalAccessException | InstantiationException e) {
                throw new ConnectException(
                        String.format(
                                "Unable to instantiate FormatterProvider %s",
                                providerClass.getName()),
                        (Throwable) e);
            }
        }
        Formatters.registerAlias(provider, aliases);
    }

    public static void registerAlias(String providerName, String... aliases) {
        FormatterProvider provider = REGISTRY.get(providerName);
        if (provider == null) {
            throw new FormatterProviderNotFoundException(
                    String.format("The '%s' FormatProvider was not found", providerName));
        }
        Formatters.registerAlias(provider, aliases);
    }

    public static void registerAlias(FormatterProvider provider, String... aliases) {
        FormatterProvider prov =
                REGISTRY.computeIfAbsent(
                        provider.name(),
                        name -> {
                            LOG.debug(
                                    "Registering FormatterProvider '{}' {}",
                                    (Object) provider.name(),
                                    (Object) provider.formatterClass().getName());
                            return provider;
                        });
        for (String alias : aliases) {
            ALIASES.computeIfAbsent(
                    alias,
                    a -> {
                        LOG.debug(
                                "Registering FormatterProvider alias '{}' to {}",
                                (Object) alias,
                                (Object) prov.name());
                        return prov.name();
                    });
        }
    }

    public static AvailableFormatters availableFormatters() {
        return Formatters.availableFormatters(name -> true, name -> true);
    }

    public static AvailableFormatters availableFormatters(
            Predicate<String> validFilter, Predicate<String> recommendedFilter) {
        LinkedHashSet<String> allowedValues = new LinkedHashSet<String>();
        REGISTRY.keySet().stream().filter(validFilter).forEach(allowedValues::add);
        ALIASES.keySet().stream().filter(validFilter).forEach(allowedValues::add);
        LinkedHashSet<String> recommendedValues = new LinkedHashSet<String>();
        REGISTRY.keySet().stream().filter(validFilter).forEach(recommendedValues::add);
        ALIASES.entrySet().stream()
                .filter(e -> recommendedFilter.test((String) e.getKey()))
                .forEach(
                        e -> {
                            recommendedValues.remove(e.getValue());
                            recommendedValues.add((String) e.getKey());
                        });
        return new AvailableFormatters(allowedValues, recommendedValues);
    }

    public static Formatter createFormatter(
            AbstractConfig connectorConfig, String formatterConfigKey)
            throws FormatterProviderNotFoundException, ConfigException {
        String formatterName = connectorConfig.getString(formatterConfigKey);
        FormatterProvider provider = Formatters.provider(formatterName);
        if (provider != null) {
            String prefix = formatterConfigKey + ".";
            Map formatterConfigs = connectorConfig.originalsWithPrefix(prefix, true);
            return provider.create(formatterConfigs);
        }
        HashSet<String> aliasesAndNames = new HashSet<String>(ALIASES.keySet());
        aliasesAndNames.addAll(REGISTRY.keySet());
        throw new FormatterProviderNotFoundException(
                String.format(
                        "Unable to find the formatter '%s' in the available set: %s",
                        formatterName, String.join((CharSequence) ",", aliasesAndNames)));
    }

    public static Collection<FormatterProvider> registeredFormatterProviders() {
        return new HashSet<FormatterProvider>(REGISTRY.values());
    }

    public static FormatterProvider provider(String providerNameOrAlias) {
        String className = ALIASES.getOrDefault(providerNameOrAlias, providerNameOrAlias);
        return REGISTRY.get(className);
    }

    public static ConfigKeys formatterConfigKeys(String formatterConfigName) {
        return Formatters.formatterConfigKeys(formatterConfigName, true, null);
    }

    public static ConfigKeys formatterConfigKeys(
            String formatterConfigName, boolean includeFormatterConfigKeys) {
        return Formatters.formatterConfigKeys(
                formatterConfigName, includeFormatterConfigKeys, null);
    }

    public static ConfigKeys formatterConfigKeys(
            String formatterConfigName, AvailableFormatters availableFormatters) {
        return Formatters.formatterConfigKeys(formatterConfigName, true, availableFormatters);
    }

    public static ConfigKeys formatterConfigKeys(
            String formatterConfigName,
            boolean includeFormatterConfigKeys,
            AvailableFormatters availableFormatters) {
        Objects.requireNonNull(formatterConfigName);
        if (Strings.isNullOrBlank((String) formatterConfigName)) {
            throw new IllegalArgumentException(
                    "The name of the configuration key may not only be whitespace");
        }
        if (availableFormatters == null) {
            availableFormatters = Formatters.availableFormatters();
        }
        ConfigKeys keys = new ConfigKeys();
        ConfigKeys.Key formatterKey =
                keys.define(formatterConfigName, ConfigDef.Type.STRING)
                        .group(DEFAULT_GROUP_NAME)
                        .noDefaultValue()
                        .importance(ConfigDef.Importance.HIGH)
                        .width(ConfigDef.Width.MEDIUM)
                        .validator((ConfigDef.Validator) availableFormatters)
                        .recommender((ConfigDef.Recommender) availableFormatters);
        if (includeFormatterConfigKeys) {
            String prefix = formatterConfigName + ".";
            availableFormatters.recommendedValues().stream()
                    .map(Formatters::provider)
                    .distinct()
                    .forEach(
                            provider -> {
                                ConfigKeys providerKeys = provider.configs();
                                providerKeys.alter(
                                        k ->
                                                Formatters.applyVisibilityRecommender(
                                                        formatterConfigName, provider, k));
                                providerKeys.prefixKeyNames(prefix);
                                keys.getOrDefine(providerKeys)
                                        .forEach(k -> formatterKey.addDependent(k.name()));
                            });
            keys.stream()
                    .filter(key -> key.name().startsWith(prefix))
                    .forEach(arg_0 -> ((ConfigKeys.Key) formatterKey).addDependent(arg_0));
        }
        return keys;
    }

    protected static void applyVisibilityRecommender(
            String formatterConfigKey, FormatterProvider provider, ConfigKeys.Key key) {
        Set<String> aliases = Formatters.nameAndAliasesFor(provider);
        ConfigDef.Recommender recommender =
                Recommenders.visibleIf(
                        (String) formatterConfigKey,
                        aliases::contains,
                        (ConfigDef.Recommender) key.recommender());
        key.recommender(recommender);
    }

    static FormatterProvider findRegistered(Class<? extends FormatterProvider> providerClass) {
        return REGISTRY.entrySet().stream()
                .map(Map.Entry::getValue)
                .filter(provider -> providerClass.equals(provider.getClass()))
                .findFirst()
                .orElse(null);
    }

    protected static Set<String> nameAndAliasesFor(FormatterProvider provider) {
        HashSet<String> all = new HashSet<String>();
        all.add(provider.name());
        all.addAll(Formatters.aliasesFor(provider.name()));
        return all;
    }

    private static Set<String> aliasesFor(String nameOrAlias) {
        return ALIASES.entrySet().stream()
                .filter(e -> ((String) e.getValue()).equalsIgnoreCase(nameOrAlias))
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
    }

    static {
        Formatters.loadAllFormatters();
    }

    public static class ConfigKeyBuilder {
        private final String formatterConfigKey;
        private Object defaultFormat = ConfigDef.NO_DEFAULT_VALUE;
        private String groupName = "Formatter";
        private int orderInGroup = 1;
        private ConfigDef.Importance importance = ConfigDef.Importance.HIGH;
        private ConfigDef.Width width = ConfigDef.Width.LONG;
        private String displayName;
        private String documentation;
        private AvailableFormatters availableFormatters = Formatters.availableFormatters();
        private boolean includeFormatterConfigKeys = true;

        public static ConfigKeyBuilder withName(String formatterConfigKeyName) {
            return new ConfigKeyBuilder(formatterConfigKeyName);
        }

        ConfigKeyBuilder(String name) {
            this.formatterConfigKey = name;
            this.displayName = name;
        }

        public ConfigKeyBuilder defaultFormat(String defaultFormat) {
            this.defaultFormat = defaultFormat;
            return this;
        }

        public ConfigKeyBuilder group(String groupName) {
            this.groupName = groupName;
            return this;
        }

        public ConfigKeyBuilder orderInGroup(int orderInGroup) {
            this.orderInGroup = orderInGroup;
            return this;
        }

        public ConfigKeyBuilder importance(ConfigDef.Importance importance) {
            this.importance = importance;
            return this;
        }

        public ConfigKeyBuilder width(ConfigDef.Width width) {
            this.width = width;
            return this;
        }

        public ConfigKeyBuilder displayName(String displayName) {
            this.displayName = displayName;
            return this;
        }

        public ConfigKeyBuilder documentation(String documentation) {
            this.documentation = documentation;
            return this;
        }

        public ConfigKeyBuilder availableFormatters(AvailableFormatters af) {
            this.availableFormatters = af != null ? af : Formatters.availableFormatters();
            return this;
        }

        public ConfigKeyBuilder includeFormatConfigKeys(boolean include) {
            this.includeFormatterConfigKeys = include;
            return this;
        }

        public void build(ConfigKeys keys) {
            Objects.requireNonNull(keys);
            ConfigKeys formatterKeys =
                    Formatters.formatterConfigKeys(
                            this.formatterConfigKey,
                            this.includeFormatterConfigKeys,
                            this.availableFormatters);
            ConfigKeys.Key formatterKey = formatterKeys.get(this.formatterConfigKey);
            formatterKey
                    .defaultValue(this.defaultFormat)
                    .importance(this.importance)
                    .width(this.width)
                    .displayName(this.displayName)
                    .group(this.groupName)
                    .addToDocumentation(this.documentation)
                    .validator((ConfigDef.Validator) this.availableFormatters)
                    .recommender((ConfigDef.Recommender) this.availableFormatters);
            keys.getOrDefine((Iterable) formatterKeys);
        }

        public void build(ConfigDef configDef) {
            Objects.requireNonNull(configDef);
            ConfigKeys keys = new ConfigKeys();
            this.build(keys);
            keys.addKeysTo(configDef, null);
        }
    }
}

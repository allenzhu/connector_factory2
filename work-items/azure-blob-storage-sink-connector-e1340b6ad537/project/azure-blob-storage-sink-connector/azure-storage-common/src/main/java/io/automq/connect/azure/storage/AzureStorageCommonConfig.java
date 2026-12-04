package io.automq.connect.azure.storage;

import io.automq.connect.utils.recommenders.Recommenders;
import io.confluent.connect.storage.Storage;
import io.confluent.connect.storage.common.StorageCommonConfig;

import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

public class AzureStorageCommonConfig extends StorageCommonConfig {
    private static final String STORAGE_GROUP = "Storage";

    public AzureStorageCommonConfig(ConfigDef configDef, Map<String, String> props) {
        super(configDef, props);
    }

    public static ConfigDef newConfigDef(
        Class<? extends Storage<?, ?>> storageClassDefault,
        String storageClassDoc,
        String storeUrlDoc) {
        ConfigDef.Recommender storageClassRecommender = Recommenders.anyOf(storageClassDefault);
        ConfigDef configDef = StorageCommonConfig.newConfigDef(storageClassRecommender);
        configDef.configKeys().remove("store.url");
        configDef.configKeys().remove("storage.class");
        configDef
                 .define(
                     "storage.class",
                     ConfigDef.Type.CLASS,
                     storageClassDefault,
                     ConfigDef.Importance.LOW,
                     storageClassDoc,
                     STORAGE_GROUP,
                     1,
                     ConfigDef.Width.NONE,
                     "Storage Class",
                     storageClassRecommender)
                 .define(
                     "store.url",
                     ConfigDef.Type.STRING,
                     STORE_URL_DEFAULT,
                     ConfigDef.Importance.LOW,
                     storeUrlDoc,
                     STORAGE_GROUP,
                     3,
                     ConfigDef.Width.NONE,
                     "Store URL");
        return configDef;
    }

    public String directoryDelimiter() {
        return this.getString("directory.delim");
    }

    public String fileDelimiter() {
        return this.getString("file.delim");
    }

    @SuppressWarnings("unchecked")
    public Class<? extends AzureStorage<?, ?>> storageClass() {
        return (Class<? extends AzureStorage<?, ?>>) (Class<?>) this.getClass("storage.class");
    }

    public String storeUrl() {
        return this.getString("store.url");
    }

    public String topicsDir() {
        return this.getString("topics.dir");
    }
}

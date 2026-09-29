package io.automq.connect.azure.storage;

import io.confluent.connect.storage.common.StorageCommonConfig;
import io.automq.connect.utils.recommenders.Recommenders;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Recommender;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.ConfigDef.Width;

public class AzureStorageCommonConfig extends StorageCommonConfig {
    private static final String STORAGE_GROUP = "Storage";

    public AzureStorageCommonConfig(ConfigDef configDef, Map<String, String> props) {
        super(configDef, props);
    }

    public static ConfigDef newConfigDef(Class storageClassDefault, String storageClassDoc, String storeUrlDoc) {
        Recommender storageClassRecommender = Recommenders.anyOf(new Object[]{storageClassDefault});
        ConfigDef configDef = StorageCommonConfig.newConfigDef(storageClassRecommender);
        configDef.configKeys().remove("store.url");
        configDef.configKeys().remove("storage.class");
        configDef.define(
            "storage.class",
            Type.CLASS,
            storageClassDefault,
            Importance.LOW,
            storageClassDoc,
            "Storage",
            1,
            Width.NONE,
            "Storage Class",
            storageClassRecommender
        )
            .define(
            "store.url",
            Type.STRING,
            STORE_URL_DEFAULT,
            Importance.LOW,
            storeUrlDoc,
            "Storage",
            3,
            Width.NONE,
            "Store URL"
        );
        return configDef;
    }

    public String directoryDelimiter() {
        return this.getString("directory.delim");
    }

    public String fileDelimiter() {
        return this.getString("file.delim");
    }

    @SuppressWarnings("unchecked")
    public Class<? extends AzureStorage> storageClass() {
        return (Class<? extends AzureStorage>)(Class<?>)this.getClass("storage.class");
    }

    public String storeUrl() {
        return this.getString("store.url");
    }

    public String topicsDir() {
        return this.getString("topics.dir");
    }
}

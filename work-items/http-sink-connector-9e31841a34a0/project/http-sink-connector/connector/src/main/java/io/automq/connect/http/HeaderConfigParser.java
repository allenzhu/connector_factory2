package io.automq.connect.http;

import com.google.common.base.Splitter;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;

import org.apache.commons.lang3.StringUtils;
import org.apache.http.Header;
import org.apache.http.message.BasicHeader;
import org.apache.kafka.common.config.ConfigException;

import java.util.List;
import java.util.Optional;

public class HeaderConfigParser {
    private static final char HTTP_HEADER_KV_SEPARATOR = ':';
    private static final HeaderConfigParser INSTANCE = new HeaderConfigParser();
    private final Splitter headerKeyValueSplitter = Splitter.on((char) ':').limit(2).trimResults();
    private final LoadingCache<String, Splitter> splitterCache;

    private HeaderConfigParser() {
        CacheLoader<String, Splitter> loader =
                new CacheLoader<String, Splitter>() {

                    public Splitter load(String key) throws Exception {
                        return Splitter.on((String) key).omitEmptyStrings().trimResults();
                    }
                };
        this.splitterCache = CacheBuilder.newBuilder().maximumSize(2L).build((CacheLoader) loader);
    }

    public static HeaderConfigParser getInstance() {
        return INSTANCE;
    }

    public List<Header> parseHeadersConfig(String configKey, String headers, String separator)
            throws ConfigException {
        ImmutableList.Builder<Header> headerBuilder = ImmutableList.builder();
        for (String headerKeyValueString :
                this.splitterCache.getUnchecked(separator).split(headers)) {
            headerBuilder.add(
                    this.parseHeaderKeyValueString(headerKeyValueString)
                            .orElseThrow(() -> new ConfigException(configKey, headers)));
        }
        return headerBuilder.build();
    }

    private Optional<Header> parseHeaderKeyValueString(String headerKeyValue) {
        if (!StringUtils.contains((CharSequence) headerKeyValue, (int) 58)) {
            return Optional.empty();
        }
        List keyValueList = this.headerKeyValueSplitter.splitToList((CharSequence) headerKeyValue);
        if (keyValueList.size() != 2
                || StringUtils.isAnyEmpty(
                (CharSequence[])
                        new CharSequence[]{
                                (CharSequence) keyValueList.get(0),
                                (CharSequence) keyValueList.get(1)
                        })) {
            return Optional.empty();
        }
        return Optional.of(
                new BasicHeader((String) keyValueList.get(0), (String) keyValueList.get(1)));
    }
}

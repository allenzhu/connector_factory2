package io.automq.connect.storage.partitioner;

import io.automq.connect.cloud.storage.source.SourceStorage;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;

import org.joda.time.DateTime;
import org.joda.time.ReadableInstant;
import org.joda.time.format.DateTimeFormat;
import org.joda.time.format.DateTimeFormatter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

public class TimeBasedPartitioner implements Partitioner {
    private static final Logger log = LoggerFactory.getLogger(TimeBasedPartitioner.class);
    protected DateTimeFormatter formatter;
    private final Map<String, TreeSet<DateTime>> times;
    private final SourceStorage storage;
    private final StorageSourceConnectorConfig config;

    public TimeBasedPartitioner(StorageSourceConnectorConfig config, SourceStorage storage) {
        this.formatter = DateTimeFormat.forPattern((String) config.getPathFormat());
        this.times = new HashMap<String, TreeSet<DateTime>>();
        this.storage = storage;
        this.config = config;
    }

    public DateTime dateFromString(String topic, String key) {
        int start = key.indexOf(topic) + topic.length();
        int end = key.lastIndexOf(this.config.getDirectoryDelimiter());
        String date = key.substring(start, end);
        return this.formatter.parseDateTime(date);
    }

    @Override
    public Set<String> getPartitions() {
        HashSet<String> commonPrefixes = new HashSet<String>(this.storage.getPartitions());
        commonPrefixes.forEach(s -> this.times.put((String) s, this.loadDateTimes((String) s)));
        return commonPrefixes;
    }

    @Override
    public boolean shouldReconfigure() {
        Map<String, TreeSet> newTimes =
            new HashSet<String>(this.storage.getPartitions())
                                                             .stream()
                                                             .collect(
                                                                 Collectors.toMap(
                                                                     Object::toString,
                                                                     s -> this.loadDateTimes((String) s)));
        return !this.times.equals(newTimes);
    }

    @Override
    public String getNextObjectName(String path, String previousObject) {
        log.trace(
            "Getting next object from topic {} using previous object {} and extension {}",
            new Object[]{path, previousObject, this.config.getExtension()});
        if (!this.times.containsKey(path)) {
            this.times.put(path, this.loadDateTimes(path));
        }
        if (previousObject == null || previousObject.isEmpty()) {
            return this.getFirstObjectForPartition(path, this.times.get(path).first());
        }
        String nextFile =
            this.storage.getNextObjectKey(path, previousObject, this.config.getExtension());
        if (this.isNextObjectNotEmptyAndHasSameDateAsPrevious(path, previousObject, nextFile)) {
            return nextFile;
        }
        DateTime nextDate = this.getNextDate(path, previousObject);
        return !Objects.isNull(nextDate) ? this.getFirstObjectForPartition(path, nextDate) : "";
    }

    private String getFirstObjectForPartition(String topic, DateTime nextDate) {
        return this.storage.getFirstObjectKey(
            topic + this.formatter.print((ReadableInstant) nextDate));
    }

    private DateTime getNextDate(String topic, String previousObject) {
        DateTime dateFrom = this.dateFromString(topic, previousObject);
        NavigableSet<DateTime> set = this.times.get(topic).tailSet(dateFrom, false);
        return !set.isEmpty() ? (DateTime) set.first() : null;
    }

    private boolean isNextObjectNotEmptyAndHasSameDateAsPrevious(
        String topic, String previousObject, String nextFileAlphabetically) {
        return !nextFileAlphabetically.isEmpty()
            && this.isPreviousDateEqualToNext(topic, previousObject, nextFileAlphabetically);
    }

    private boolean isPreviousDateEqualToNext(
        String topic, String previousObject, String nextFileAlphabetically) {
        return this.dateFromString(topic, nextFileAlphabetically)
                   .isEqual((ReadableInstant) this.dateFromString(topic, previousObject));
    }

    public TreeSet<DateTime> loadDateTimes(String topic) {
        TreeSet<DateTime> returnSet = new TreeSet<DateTime>();
        this.storage
                    .getObjects(topic)
                    .forEach(object -> returnSet.add(this.dateFromString(topic, (String) object)));
        return returnSet;
    }
}

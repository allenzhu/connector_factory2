package io.automq.connect.http.writer;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.automq.connect.formatter.api.Formatter;
import io.automq.connect.formatter.json.JsonFormatter;
import io.automq.connect.http.config.HttpSinkConfig;

import org.apache.kafka.connect.sink.SinkRecord;

import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class BodyFormatterFactory {
    public static BodyFormatter create(HttpSinkConfig config) {
        if (config.getRequestBodyFormat().equals((Object) HttpSinkConfig.RecordFormat.JSON)) {
            return new JsonBodyFormatter(config);
        }
        return new StringBodyFormatter(config);
    }

    static class JsonBodyFormatter implements BodyFormatter {
        private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
        private final HttpSinkConfig config;
        private final Formatter jsonFormatter;

        public JsonBodyFormatter(HttpSinkConfig config) {
            this.config = config;
            this.jsonFormatter = new JsonFormatter(config.jsonFormatterConfig());
        }

        @Override
        public String formatBody(List<SinkRecord> records) throws IOException {
            boolean useJsonArray;
            StringWriter writer = new StringWriter();
            JsonGenerator generator =
                    OBJECT_MAPPER.writer().getFactory().createGenerator((Writer) writer);
            boolean bl = useJsonArray = this.config.isBatchJsonAsArray() || records.size() != 1;
            if (useJsonArray) {
                generator.writeStartArray();
            }
            for (SinkRecord record : records) {
                generator.writeRawValue(
                        new String(this.jsonFormatter.formatValue(record), StandardCharsets.UTF_8));
            }
            if (useJsonArray) {
                generator.writeEndArray();
            }
            generator.flush();
            return this.config.getBatchPrefix() + writer + this.config.getBatchSuffix();
        }
    }

    static class StringBodyFormatter implements BodyFormatter {
        private final HttpSinkConfig config;

        public StringBodyFormatter(HttpSinkConfig config) {
            this.config = config;
        }

        @Override
        public String formatBody(List<SinkRecord> records) {
            return records.stream()
                    .map(
                            record ->
                                    this.buildRecord(
                                            this.config.getRegexReplacements(),
                                            (SinkRecord) record))
                    .collect(
                            Collectors.joining(
                                    this.config.getBatchSeparator(),
                                    this.config.getBatchPrefix(),
                                    this.config.getBatchSuffix()));
        }

        private String buildRecord(Map<Pattern, String> replacements, SinkRecord record) {
            Objects.requireNonNull(record.value(), "Record value should not be null");
            String key = Objects.toString(record.key(), "");
            String value = record.value().toString();
            return this.getRegexReplacement(replacements, record, key, value);
        }

        private String getRegexReplacement(
                Map<Pattern, String> replacements, SinkRecord record, String key, String value) {
            for (Map.Entry<Pattern, String> replacement : replacements.entrySet()) {
                value =
                        replacement
                                .getKey()
                                .matcher(value)
                                .replaceAll(
                                        replacement
                                                .getValue()
                                                .replace("${key}", key)
                                                .replace("${topic}", record.topic()));
            }
            return value;
        }
    }
}

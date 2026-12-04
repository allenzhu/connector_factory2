package io.automq.connect.cloud.storage.source.format;

import com.opencsv.CSVParserBuilder;
import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.ICSVParser;
import com.opencsv.RFC4180ParserBuilder;
import com.opencsv.exceptions.CsvValidationException;

import io.automq.connect.cloud.storage.errorhandler.MalformedDataException;
import io.automq.connect.cloud.storage.source.StorageObjectFormat;
import io.automq.connect.cloud.storage.source.StorageSourceConnectorConfig;
import io.automq.connect.cloud.storage.source.util.CsvConverter;
import io.automq.connect.cloud.storage.source.util.ValueOffset;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.util.Arrays;

public class CloudStorageCsvFormat extends StorageObjectFormat {
    private final ICSVParser csvParser;
    private StorageSourceConnectorConfig config;
    private static final Logger log = LoggerFactory.getLogger(CloudStorageCsvFormat.class);
    private static final String EXTENSION = ".csv";
    private CSVReader reader = null;
    private CsvConverter converter;

    public CloudStorageCsvFormat(StorageSourceConnectorConfig config) {
        this.config = config;
        this.csvParser = this.createCsvParser();
    }

    @Override
    public ValueOffset extractRecord(InputStream content, long objectSize, long offset) {
        try {
            if (offset == 0L) {
                this.reader =
                        this.createCsvReader(
                                new InputStreamReader(content, this.config.getCharset()),
                                this.csvParser);
                String[] fieldNames = this.getFieldNames();
                Schema valueSchema = this.createValueSchema(fieldNames);
                this.converter = new CsvConverter(fieldNames, valueSchema);
            }
            String[] line = this.reader.readNext();
            SchemaAndValue value = this.converter.toConnectData(line);
            boolean isEof = this.isEof();
            if (isEof) {
                this.reader.close();
            }
            return new ValueOffset(value, offset + 1L, this.isEof());
        } catch (CsvValidationException | IOException e) {
            throw new MalformedDataException(
                    "error when reading line. Cause: " + e.getClass().getName());
        }
    }

    @Override
    public String getExtension() {
        return EXTENSION;
    }

    @Override
    public void skip(InputStream content, long offset) {
        this.reader =
                this.createCsvReader(
                        new InputStreamReader(content, this.config.getCharset()), this.csvParser);
        try {
            String[] fieldNames = this.getFieldNames();
            Schema valueSchema = this.createValueSchema(fieldNames);
            this.converter = new CsvConverter(fieldNames, valueSchema);
            this.reader.skip((int) offset);
        } catch (CsvValidationException | IOException e) {
            throw new MalformedDataException(
                    "Failed to skip to offset. Cause: " + e.getClass().getName());
        }
    }

    private String[] getFieldNames() throws IOException, CsvValidationException {
        String[] fieldNames =
                this.config.getFirstRowAsHeader() ? this.readHeaderRow() : this.generateHeaders();
        if (!this.isValidFields(fieldNames)) {
            throw new MalformedDataException("Headers row contains empty name");
        }
        return fieldNames;
    }

    private String[] readHeaderRow() throws CsvValidationException, IOException {
        return this.reader.readNext();
    }

    private String[] generateHeaders() throws IOException {
        String[] row = this.reader.peek();
        String[] headers = new String[row.length];
        for (int i = 1; i <= row.length; ++i) {
            headers[i - 1] = String.format("column%02d", i);
        }
        return headers;
    }

    private Schema createValueSchema(String[] fieldNames) {
        if (this.config.getValueSchema() != null) {
            return this.config.getValueSchema();
        }
        SchemaBuilder schemaBuilder = new SchemaBuilder(Schema.Type.STRUCT);
        for (String field : fieldNames) {
            schemaBuilder.field(field, Schema.OPTIONAL_STRING_SCHEMA);
        }
        return schemaBuilder.build();
    }

    private boolean isEof() throws IOException {
        return this.reader.peek() == null;
    }

    private CSVReader createCsvReader(Reader reader, ICSVParser parser) {
        return new CSVReaderBuilder(reader)
                .withCSVParser(parser)
                .withKeepCarriageReturn(this.config.shouldKeepCarriageReturn())
                .withSkipLines(this.config.getSkipLines())
                .withFieldAsNull(this.config.getCsvNullFieldIndicator())
                .build();
    }

    private ICSVParser createCsvParser() {
        ICSVParser parser =
                this.config.useRfc4180Parser()
                        ? new RFC4180ParserBuilder()
                        .withQuoteChar(this.config.getCsvQuoteChar())
                        .withSeparator(this.config.getCsvSeparator())
                        .withFieldAsNull(this.config.getCsvNullFieldIndicator())
                        .build()
                        : new CSVParserBuilder()
                        .withEscapeChar(this.config.getCsvEscapeChar())
                        .withIgnoreLeadingWhiteSpace(
                                this.config.shouldIgnoreLeadingWhitespaces())
                        .withIgnoreQuotations(this.config.shouldIgnoreQuotations())
                        .withQuoteChar(this.config.getCsvQuoteChar())
                        .withSeparator(this.config.getCsvSeparator())
                        .withStrictQuotes(this.config.isStrictQuotes())
                        .withFieldAsNull(this.config.getCsvNullFieldIndicator())
                        .build();
        return parser;
    }

    private boolean isValidFields(String[] fieldNames) {
        return fieldNames != null
                && fieldNames.length > 0
                && Arrays.stream(fieldNames).map(String::trim).noneMatch(String::isEmpty);
    }
}

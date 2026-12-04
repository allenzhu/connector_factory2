package io.automq.connect.parquet.format.reader;

import io.automq.connect.cloud.storage.inputstream.CloudObjectInputStream;
import io.automq.connect.parquet.format.exception.UnSupportedStreamTypeException;

import org.apache.avro.generic.GenericData;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.io.api.RecordMaterializer;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;

public class RecordExtractor {
    private static final Logger log = LoggerFactory.getLogger(RecordExtractor.class);

    public List<ParquetSchemaRecord> getParquetRecords(InputStream inputStream) throws IOException {
        PageReadStore pages;
        ArrayList<ParquetSchemaRecord> grecords = new ArrayList<ParquetSchemaRecord>();
        if (!(inputStream instanceof FileInputStream
                || inputStream instanceof FSDataInputStream
                || inputStream instanceof CloudObjectInputStream)) {
            log.error(
                    "Unsupported type of InputStream {}",
                    (Object) inputStream.getClass().getName());
            throw new UnSupportedStreamTypeException(
                    "InputStream expected of type "
                            + FileInputStream.class.getName()
                            + " or "
                            + FSDataInputStream.class.getName()
                            + " or "
                            + CloudObjectInputStream.class.getName()
                            + " but found "
                            + inputStream.getClass().getName());
        }
        ParquetInputFile inputFile = new ParquetInputFile(inputStream);
        ParquetFileReader reader = ParquetFileReader.open((InputFile) inputFile);
        MessageType schema = reader.getFooter().getFileMetaData().getSchema();
        while ((pages = reader.readNextRowGroup()) != null) {
            long rows = pages.getRowCount();
            MessageColumnIO columnIO = new ColumnIOFactory().getColumnIO(schema);
            RecordReader recordReader =
                    columnIO.getRecordReader(
                            pages, (RecordMaterializer) new GroupRecordConverter(schema));
            int i = 0;
            while ((long) i < rows) {
                SimpleGroup simpleGroup = (SimpleGroup) recordReader.read();
                GenericData.Record record =
                        new GenericData.Record(new AvroSchemaConverter().convert(schema));
                block20:
                for (int j = 0; j < simpleGroup.getType().getFields().size(); ++j) {
                    Type type = simpleGroup.getType().getType(j);
                    switch (type.asPrimitiveType().getPrimitiveTypeName().toString()) {
                        case "FLOAT":
                        {
                            record.put(j, (Object) Float.valueOf(simpleGroup.getFloat(j, 0)));
                            continue block20;
                        }
                        case "INT32":
                        {
                            record.put(j, (Object) simpleGroup.getInteger(j, 0));
                            continue block20;
                        }
                        case "INT64":
                        {
                            record.put(j, (Object) simpleGroup.getLong(j, 0));
                            continue block20;
                        }
                        case "INT96":
                        {
                            record.put(j, (Object) simpleGroup.getLong(j, 0));
                            continue block20;
                        }
                        case "DOUBLE":
                        {
                            record.put(j, (Object) simpleGroup.getDouble(j, 0));
                            continue block20;
                        }
                        case "BOOLEAN":
                        {
                            record.put(j, (Object) simpleGroup.getBoolean(j, 0));
                            continue block20;
                        }
                        case "BINARY":
                        {
                            record.put(j, (Object) simpleGroup.getString(j, 0));
                            continue block20;
                        }
                        default:
                        {
                            record.put(j, (Object) simpleGroup.getString(j, 0));
                        }
                    }
                }
                grecords.add(
                        new ParquetSchemaRecord(record, new AvroSchemaConverter().convert(schema)));
                ++i;
            }
        }
        log.info("Reader Closed");
        return grecords;
    }

    public List<ParquetSchemaRecord> getParquetSchemaRecords(InputStream inputStream)
            throws IOException {
        ArrayList<ParquetSchemaRecord> grecords = new ArrayList<ParquetSchemaRecord>();
        if (!(inputStream instanceof FileInputStream
                || inputStream instanceof FSDataInputStream
                || inputStream instanceof CloudObjectInputStream)) {
            log.error(
                    "Unsupported type of InputStream {}",
                    (Object) inputStream.getClass().getName());
            throw new UnSupportedStreamTypeException(
                    "InputStream expected of type "
                            + FileInputStream.class.getName()
                            + " or "
                            + FSDataInputStream.class.getName()
                            + " or "
                            + CloudObjectInputStream.class.getName()
                            + " but found "
                            + inputStream.getClass().getName());
        }
        ParquetInputFile inputFile = new ParquetInputFile(inputStream);
        try (ParquetReader recordAvroParquetReader =
                    AvroParquetReader.builder((InputFile) inputFile).build();) {
            GenericData.Record record;
            while ((record = (GenericData.Record) recordAvroParquetReader.read()) != null) {
                grecords.add(new ParquetSchemaRecord(record, record.getSchema()));
            }
        }
        return grecords;
    }

    public void skip(InputStream inputStream, long offset) throws IOException {
        if (!(inputStream instanceof FileInputStream)
                && !(inputStream instanceof FSDataInputStream)) {
            log.error(
                    "Unsupported type of InputStream {}",
                    (Object) inputStream.getClass().getName());
            throw new UnSupportedStreamTypeException(
                    "InputStream expected of type "
                            + FileInputStream.class.getName()
                            + " or "
                            + FSDataInputStream.class.getName()
                            + " but found "
                            + inputStream.getClass().getName());
        }
        log.debug("Reading records from {}", (Object) inputStream.getClass().getName());
        ParquetInputFile inputFile = new ParquetInputFile(inputStream);
        ParquetFileReader reader = ParquetFileReader.open((InputFile) inputFile);
        int i = 0;
        while ((long) i < offset) {
            reader.skipNextRowGroup();
            ++i;
        }
    }
}

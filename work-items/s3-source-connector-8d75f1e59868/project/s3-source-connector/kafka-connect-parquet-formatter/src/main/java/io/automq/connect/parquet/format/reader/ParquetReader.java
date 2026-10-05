package io.automq.connect.parquet.format.reader;

import io.automq.connect.cloud.storage.inputstream.CloudObjectInputStream;
import io.automq.connect.parquet.format.exception.UnSupportedStreamTypeException;

import org.apache.avro.generic.GenericData;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.io.InputFile;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Iterator;

public class ParquetReader implements Iterator<ParquetReader.ParquetRecord> {
    private static final Logger log = LoggerFactory.getLogger(ParquetReader.class);
    private int currentRow = 0;
    private final org.apache.parquet.hadoop.ParquetReader<GenericData.Record>
        recordAvroParquetReader;
    private final long totalRows;

    public ParquetReader(InputStream inputStream) throws IOException {
        if (!(inputStream instanceof CloudObjectInputStream)) {
            log.error(
                "Unsupported type of InputStream {}",
                (Object) inputStream.getClass().getName());
            throw new UnSupportedStreamTypeException(
                "InputStream expected of type  or "
                    + CloudObjectInputStream.class.getName()
                    + " but found "
                    + inputStream.getClass().getName());
        }
        ParquetInputFile inputFile = new ParquetInputFile(inputStream);
        this.recordAvroParquetReader =
            AvroParquetReader.<GenericData.Record>builder((InputFile) inputFile)
                             .withDataModel(new GenericData())
                             .build();
        this.totalRows = this.getRowCount(inputStream);
    }

    private long getRowCount(InputStream inputStream) throws IOException {
        try {
            ParquetInputFile inputFile = new ParquetInputFile(inputStream);
            ParquetFileReader reader = ParquetFileReader.open((InputFile) inputFile);
            long l = reader.getRecordCount();
            return l;
        } finally {
            inputStream.reset();
        }
    }

    @Override
    public boolean hasNext() {
        return (long) this.currentRow < this.totalRows;
    }

    @Override
    public ParquetRecord next() {
        try {
            GenericData.Record record = (GenericData.Record) this.recordAvroParquetReader.read();
            return new ParquetRecord(
                new ParquetSchemaRecord(record, record.getSchema()), this.currentRow++);
        } catch (IOException e) {
            throw new ConnectException("Failed to read next record from Parquet file", e);
        }
    }

    public long size() {
        return this.totalRows;
    }

    public class ParquetRecord {
        private final ParquetSchemaRecord record;
        private final long offset;

        ParquetRecord(ParquetSchemaRecord record, long offset) {
            this.record = record;
            this.offset = offset;
        }

        public ParquetSchemaRecord getRecord() {
            return this.record;
        }

        public long getOffset() {
            return this.offset;
        }
    }
}

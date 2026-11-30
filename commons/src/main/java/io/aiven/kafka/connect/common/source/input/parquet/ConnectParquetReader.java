/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.aiven.kafka.connect.common.source.input.parquet;

import java.io.Closeable;
import java.io.IOException;

import org.apache.avro.generic.GenericRecord;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.io.InputFile;

/**
 * Reads a Parquet file as Avro records which Kafka Connect can use: column names are legal in Avro, a list is a plain
 * array, decimals keep their scale and INT96 values are timestamps.
 */
public final class ConnectParquetReader implements Closeable {

    private final ConnectAvroReadSupport readSupport;
    private final ParquetReader<GenericRecord> reader;
    private ConnectTypeConverter converter;

    public ConnectParquetReader(final InputFile file) throws IOException {
        readSupport = new ConnectAvroReadSupport();
        reader = new Builder(file, readSupport)
                // without this the old compatibility reader is used, which for example cannot read a UUID
                .set(AvroReadSupport.AVRO_COMPATIBILITY, "false")
                .set(AvroSchemaConverter.ADD_LIST_ELEMENT_RECORDS, "false")
                .build();
    }

    /**
     * Reads the next record.
     *
     * @return the next record, or {@code null} at the end of the file.
     * @throws IOException
     *             if the file cannot be read.
     */
    public GenericRecord read() throws IOException {
        final GenericRecord record = reader.read();
        if (record == null) {
            return null;
        }
        if (converter == null) {
            converter = new ConnectTypeConverter(readSupport.getRecordSchema());
        }
        return converter.convert(record);
    }

    @Override
    public void close() throws IOException {
        reader.close();
    }

    private static final class Builder extends ParquetReader.Builder<GenericRecord> {
        private final ReadSupport<GenericRecord> support;

        Builder(final InputFile file, final ReadSupport<GenericRecord> support) {
            super(file);
            this.support = support;
        }

        @Override
        protected ReadSupport<GenericRecord> getReadSupport() {
            return support;
        }
    }
}

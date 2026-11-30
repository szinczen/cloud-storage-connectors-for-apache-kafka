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

package io.aiven.kafka.connect.common.source.input;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.runtime.errors.ToleranceType;

import io.aiven.kafka.connect.common.config.SourceCommonConfig;
import io.aiven.kafka.connect.common.source.input.parquet.LocalInputFile;
import io.aiven.kafka.connect.common.source.task.Context;

import io.confluent.connect.avro.AvroData;
import org.apache.commons.io.function.IOSupplier;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ParquetReadErrorTest {

    private static final String NAME = "folder/broken.parquet";

    @TempDir
    Path directory;

    private static Context<String> context() {
        final Context<String> context = new Context<>(NAME);
        context.setTopic("topic");
        context.setPartition(0);
        return context;
    }

    private static SourceCommonConfig config(final ToleranceType tolerance) {
        final SourceCommonConfig config = mock(SourceCommonConfig.class);
        when(config.getErrorsTolerance()).thenReturn(tolerance);
        return config;
    }

    private static ParquetTransformer parquet() {
        return new ParquetTransformer(new AvroData(100));
    }

    /** A file of several row groups where the second one is damaged, so that reading fails part way through. */
    private byte[] damagedSecondRowGroup() throws IOException {
        final MessageType schema = MessageTypeParser.parseMessageType("message spark_schema { required int32 id; }");
        final Path file = directory.resolve("groups.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withRowGroupSize(512L)
                .withPageSize(256)
                .withDictionaryEncoding(false)
                .build()) {
            final SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (int i = 0; i < 2000; i++) {
                writer.write(factory.newGroup().append("id", i));
            }
        }
        final long start;
        try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file))) {
            assertThat(reader.getFooter().getBlocks()).hasSizeGreaterThan(1);
            start = reader.getFooter().getBlocks().get(1).getStartingPos();
        }
        final byte[] bytes = Files.readAllBytes(file);
        Arrays.fill(bytes, (int) start, (int) start + 16, (byte) 0xFF);
        return bytes;
    }

    @Test
    void brokenFileFailsWithTheFileNameAndTheReason() {
        final byte[] data = "this is not parquet".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> parquet()
                .getRecords(() -> new ByteArrayInputStream(data), data.length, context(), config(ToleranceType.NONE), 0)
                .count()).isInstanceOf(ParquetReadException.class)
                .hasMessageStartingWith("Parquet read error: could not read '" + NAME + "': ")
                .hasMessageContaining("is not a Parquet file");
    }

    @Test
    void failedDownloadFailsByDefault() {
        final IOSupplier<InputStream> download = () -> {
            throw new IOException("connection reset");
        };
        assertThatThrownBy(() -> parquet().getRecords(download, 1, context(), null, 0).count())
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Parquet read error: could not read '" + NAME + "': IOException: connection reset")
                .hasCauseInstanceOf(IOException.class);
    }

    @Test
    void errorPartWayThroughIsNotTreatedAsTheEndOfTheFile() throws IOException {
        final byte[] data = damagedSecondRowGroup();
        final List<SchemaAndValue> received = new ArrayList<>();
        assertThatThrownBy(() -> parquet()
                .getRecords(() -> new ByteArrayInputStream(data), data.length, context(), config(ToleranceType.NONE), 0)
                .forEach(received::add)).isInstanceOf(ParquetReadException.class);
        assertThat(received).isNotEmpty().hasSizeLessThan(2000);
    }

    @Test
    void toleranceAllSkipsTheRestOfTheFile() throws IOException {
        final byte[] data = damagedSecondRowGroup();
        final List<SchemaAndValue> received = new ArrayList<>();
        parquet().getRecords(() -> new ByteArrayInputStream(data), data.length, context(), config(ToleranceType.ALL), 0)
                .forEach(received::add);
        assertThat(received).isNotEmpty().hasSizeLessThan(2000);
    }

    @Test
    @SuppressWarnings("PMD.CloseResource") // a JsonConverter holds no resources
    void otherFormatsBehaveAsBefore() {
        final JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", "false"), false);
        final byte[] data = "{\"a\":1}\nbroken\n{\"a\":3}\n".getBytes(StandardCharsets.UTF_8);
        assertThat(new JsonTransformer(converter).getRecords(() -> new ByteArrayInputStream(data), data.length,
                context(), config(ToleranceType.NONE), 0)).hasSize(1);
    }
}

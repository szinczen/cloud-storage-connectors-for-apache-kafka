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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;

import io.aiven.kafka.connect.common.source.input.InputFormat;
import io.aiven.kafka.connect.common.source.input.TransformerFactory;
import io.aiven.kafka.connect.common.source.task.Context;

import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Every way a list can be laid out in a Parquet file has to arrive as a plain list of the values, including the
 * backward compatibility layouts of the Parquet specification.
 */
class ParquetListLayoutsTest {

    private static final String SCHEMA = "message spark_schema {"
            + " optional group standard (LIST) { repeated group list { optional int32 element; } }"
            + " optional group spark_legacy (LIST) { repeated group bag { optional int32 array; } }"
            + " optional group two_level (LIST) { repeated int32 array; }"
            + " optional group item_name (LIST) { repeated group list { optional int32 item; } }"
            + " optional group structs (LIST) { repeated group list { optional group element {"
            + "   optional int32 net (DECIMAL(9,2)); optional int96 at; } } }"
            + " optional group legacy_structs (LIST) { repeated group bag { optional group array {"
            + "   optional int32 net (DECIMAL(9,2)); optional int96 at; } } }"
            + " optional group array_group (LIST) { repeated group array { optional int32 net (DECIMAL(9,2)); } }"
            + " optional group named (LIST) { repeated group named_tuple { optional int32 net (DECIMAL(9,2)); } }"
            + " optional group two_fields (LIST) { repeated group element {"
            + "   optional int32 net (DECIMAL(9,2)); optional int96 at; } }"
            + " optional group nested (LIST) { repeated group list { optional group element (LIST) {"
            + "   repeated group list { optional int32 element (DECIMAL(9,2)); } } } }"
            + " optional group two_level_decimals (LIST) { repeated int32 array (DECIMAL(9,2)); }"
            + " optional group two_level_times (LIST) { repeated int96 array; }"
            + " optional group map_of_lists (MAP) { repeated group key_value { required binary key (UTF8);"
            + "   optional group value (LIST) { repeated group list { optional int96 element; } } } }"
            + " optional group list_of_maps (LIST) { repeated group list { optional group element (MAP) {"
            + "   repeated group key_value { required binary key (UTF8); optional int32 value (DECIMAL(9,2)); } } } }"
            + " }";

    private static final Instant MOMENT = Instant.parse("2026-11-30T12:34:56.789Z");
    private static final BigDecimal MONEY = new BigDecimal("12.34");

    private static List<Map<String, Object>> rows;

    @BeforeAll
    static void writeAndRead(@TempDir final Path directory) throws IOException {
        final MessageType schema = MessageTypeParser.parseMessageType(SCHEMA);
        final Path file = directory.resolve("lists.parquet");
        final SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .build()) {
            writer.write(filledRow(factory.newGroup()));
            writer.write(factory.newGroup()); // every list is missing
            writer.write(emptyRow(factory.newGroup()));
        }
        rows = TransformerFactory.getTransformer(InputFormat.PARQUET)
                .getRecords(() -> Files.newInputStream(file), 1, new Context<>("key"), null, 0)
                .map(SchemaAndValue::value)
                .map(value -> asMap((Struct) value))
                .collect(Collectors.toList());
    }

    private static Binary int96(final Instant instant) {
        final ByteBuffer buffer = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN);
        buffer.putLong(Math.floorMod(instant.getEpochSecond(), 86_400L) * 1_000_000_000L + instant.getNano())
                .putInt(Math.toIntExact(Math.floorDiv(instant.getEpochSecond(), 86_400L) + 2_440_588L));
        return Binary.fromConstantByteArray(buffer.array());
    }

    private static void fillStruct(final Group struct) {
        struct.append("net", 1234).append("at", int96(MOMENT));
    }

    private static Group filledRow(final Group row) {
        final Group standard = row.addGroup("standard");
        standard.addGroup("list").append("element", 1);
        standard.addGroup("list"); // a null element
        standard.addGroup("list").append("element", 3);
        final Group legacy = row.addGroup("spark_legacy");
        legacy.addGroup("bag").append("array", 1);
        legacy.addGroup("bag"); // a null element
        row.addGroup("two_level").append("array", 1).append("array", 2);
        row.addGroup("item_name").addGroup("list").append("item", 7);
        fillStruct(row.addGroup("structs").addGroup("list").addGroup("element"));
        fillStruct(row.addGroup("legacy_structs").addGroup("bag").addGroup("array"));
        row.addGroup("array_group").addGroup("array").append("net", 1234);
        row.addGroup("named").addGroup("named_tuple").append("net", 1234);
        fillStruct(row.addGroup("two_fields").addGroup("element"));
        final Group nested = row.addGroup("nested");
        final Group inner = nested.addGroup("list").addGroup("element");
        inner.addGroup("list").append("element", 1234);
        inner.addGroup("list").append("element", -5);
        nested.addGroup("list").addGroup("element"); // an empty inner list
        nested.addGroup("list"); // a null inner list
        row.addGroup("two_level_decimals").append("array", 1234).append("array", -1);
        row.addGroup("two_level_times").append("array", int96(MOMENT));
        final Group entry = row.addGroup("map_of_lists").addGroup("key_value");
        entry.append("key", "k");
        entry.addGroup("value").addGroup("list").append("element", int96(MOMENT));
        final Group map = row.addGroup("list_of_maps").addGroup("list").addGroup("element");
        map.addGroup("key_value").append("key", "k").append("value", 1234);
        return row;
    }

    private static Group emptyRow(final Group row) {
        for (final String name : List.of("standard", "spark_legacy", "two_level", "structs", "nested")) {
            row.addGroup(name);
        }
        return row;
    }

    private static Map<String, Object> asMap(final Struct struct) {
        final Map<String, Object> result = new LinkedHashMap<>();
        for (final Field field : struct.schema().fields()) {
            result.put(field.name(), plain(struct.get(field)));
        }
        return result;
    }

    private static Object plain(final Object value) {
        if (value instanceof Struct) {
            return asMap((Struct) value);
        }
        if (value instanceof List) {
            return ((List<?>) value).stream()
                    .map(ParquetListLayoutsTest::plain)
                    .collect(Collectors.toCollection(ArrayList::new));
        }
        if (value instanceof Map) {
            final Map<Object, Object> result = new LinkedHashMap<>();
            ((Map<?, ?>) value).forEach((key, item) -> result.put(key.toString(), plain(item)));
            return result;
        }
        return value instanceof java.util.Date ? ((java.util.Date) value).toInstant() : value;
    }

    private static Map<String, Object> struct() {
        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("net", MONEY);
        result.put("at", MOMENT);
        return result;
    }

    @Test
    void listsOfValues() {
        final Map<String, Object> row = rows.get(0);
        assertThat(row.get("standard")).isEqualTo(Arrays.asList(1, null, 3));
        assertThat(row.get("spark_legacy")).isEqualTo(Arrays.asList(1, null));
        assertThat(row.get("two_level")).isEqualTo(List.of(1, 2));
        assertThat(row.get("item_name")).isEqualTo(List.of(7));
        assertThat(row.get("two_level_decimals")).isEqualTo(List.of(MONEY, new BigDecimal("-0.01")));
        assertThat(row.get("two_level_times")).isEqualTo(List.of(MOMENT));
    }

    @Test
    void listsOfStructs() {
        final Map<String, Object> row = rows.get(0);
        assertThat(row.get("structs")).isEqualTo(List.of(struct()));
        assertThat(row.get("legacy_structs")).isEqualTo(List.of(struct()));
        assertThat(row.get("two_fields")).isEqualTo(List.of(struct()));
        assertThat(row.get("array_group")).isEqualTo(List.of(Map.of("net", MONEY)));
        assertThat(row.get("named")).isEqualTo(List.of(Map.of("net", MONEY)));
    }

    @Test
    void nestedListsAndMaps() {
        final Map<String, Object> row = rows.get(0);
        assertThat(row.get("nested"))
                .isEqualTo(Arrays.asList(List.of(MONEY, new BigDecimal("-0.05")), List.of(), null));
        assertThat(row.get("map_of_lists")).isEqualTo(Map.of("k", List.of(MOMENT)));
        assertThat(row.get("list_of_maps")).isEqualTo(List.of(Map.of("k", MONEY)));
    }

    @Test
    void missingAndEmptyListsAreDifferent() {
        assertThat(rows).hasSize(3);
        for (final String name : List.of("standard", "spark_legacy", "two_level", "structs", "nested")) {
            assertThat(rows.get(1).get(name)).as(name).isNull();
            assertThat(rows.get(2).get(name)).as(name).isEqualTo(List.of());
        }
    }

    @Test
    void longListKeepsOrder(@TempDir final Path directory) throws IOException {
        final MessageType schema = MessageTypeParser.parseMessageType(
                "message spark_schema { optional group values (LIST) { repeated group list { optional int32 element; } } }");
        final Path file = directory.resolve("long.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .build()) {
            final Group row = new SimpleGroupFactory(schema).newGroup();
            final Group values = row.addGroup("values");
            IntStream.range(0, 100_000).forEach(i -> values.addGroup("list").append("element", i));
            writer.write(row);
        }
        final Struct result = (Struct) TransformerFactory.getTransformer(InputFormat.PARQUET)
                .getRecords(() -> Files.newInputStream(file), 1, new Context<>("key"), null, 0)
                .findFirst()
                .orElseThrow()
                .value();
        assertThat(result.<Integer>getArray("values"))
                .containsExactlyElementsOf(IntStream.range(0, 100_000).boxed().collect(Collectors.toList()));
    }

    /** parquet-avro cannot read these, so they have to fail loudly instead of giving no records. */
    @Test
    void repeatedFieldWithoutListAnnotationIsReportedAsAReadError(@TempDir final Path directory) throws IOException {
        final MessageType schema = MessageTypeParser
                .parseMessageType("message spark_schema { repeated int32 values; }");
        final Path file = directory.resolve("repeated.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .build()) {
            writer.write(new SimpleGroupFactory(schema).newGroup().append("values", 1));
        }
        assertThatThrownBy(() -> TransformerFactory.getTransformer(InputFormat.PARQUET)
                .getRecords(() -> Files.newInputStream(file), 1, new Context<>("key"), null, 0)
                .count()).hasMessageStartingWith("Parquet read error: could not read 'key': ");
    }
}

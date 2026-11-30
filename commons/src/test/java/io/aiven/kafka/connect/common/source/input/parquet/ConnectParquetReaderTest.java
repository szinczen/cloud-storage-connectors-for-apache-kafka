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

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.kafka.connect.data.Date;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.data.Timestamp;

import io.aiven.kafka.connect.common.source.input.InputFormat;
import io.aiven.kafka.connect.common.source.input.TransformerFactory;
import io.aiven.kafka.connect.common.source.task.Context;

import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Reads files laid out the way Spark writes them, without an Avro schema inside the file. */
class ConnectParquetReaderTest {

    @TempDir
    Path directory;

    private static final Instant MOMENT = Instant.parse("2026-11-30T12:34:56.789123Z");
    private static final Instant BEFORE_1970 = Instant.parse("1969-12-31T23:59:59.500Z");

    private static Binary int96(final Instant instant) {
        final long day = Math.floorDiv(instant.getEpochSecond(), 86_400L);
        final long nanosOfDay = Math.floorMod(instant.getEpochSecond(), 86_400L) * 1_000_000_000L + instant.getNano();
        final ByteBuffer buffer = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN);
        buffer.putLong(nanosOfDay).putInt(Math.toIntExact(day + 2_440_588L));
        return Binary.fromConstantByteArray(buffer.array());
    }

    private static Binary sixteenBytes(final BigInteger value) {
        final byte[] bytes = value.toByteArray();
        final byte[] result = new byte[16];
        Arrays.fill(result, value.signum() < 0 ? (byte) -1 : 0);
        System.arraycopy(bytes, 0, result, result.length - bytes.length, bytes.length);
        return Binary.fromConstantByteArray(result);
    }

    private static MessageType schema() {
        return Types.buildMessage()
                .optional(INT32)
                .as(LogicalTypeAnnotation.decimalType(2, 9))
                .named("price")
                .optional(INT64)
                .as(LogicalTypeAnnotation.decimalType(4, 18))
                .named("total")
                .optional(FIXED_LEN_BYTE_ARRAY)
                .length(16)
                .as(LogicalTypeAnnotation.decimalType(10, 38))
                .named("big")
                .optional(INT96)
                .named("created at")
                .optional(INT32)
                .named("order-id")
                .optional(INT32)
                .named("order_id")
                .optional(INT32)
                .as(LogicalTypeAnnotation.dateType())
                .named("day")
                .optional(FIXED_LEN_BYTE_ARRAY)
                .length(16)
                .as(LogicalTypeAnnotation.uuidType())
                .named("ref")
                .optionalList()
                .optionalElement(BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("tags")
                .optionalList()
                .optionalGroupElement()
                .optional(INT96)
                .named("at")
                .optional(INT32)
                .as(LogicalTypeAnnotation.decimalType(2, 9))
                .named("net amount")
                .named("events")
                .named("spark_schema");
    }

    private List<Struct> read(final Path file) {
        return TransformerFactory.getTransformer(InputFormat.PARQUET)
                .getRecords(() -> Files.newInputStream(file), Files.exists(file) ? 1 : 0, new Context<>("key"), null, 0)
                .map(SchemaAndValue::value)
                .map(Struct.class::cast)
                .collect(Collectors.toList());
    }

    private Path write() throws IOException {
        final MessageType schema = schema();
        final Path file = directory.resolve("spark.parquet");
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .build()) {
            final Group row = new SimpleGroupFactory(schema).newGroup()
                    .append("price", -123_456)
                    .append("total", 123_456_789L)
                    .append("big", sixteenBytes(new BigInteger("-12345600000000000000000000000000000001")))
                    .append("created at", int96(MOMENT))
                    .append("order-id", 1)
                    .append("order_id", 2)
                    .append("day", 20_787)
                    .append("ref",
                            Binary.fromConstantByteArray(ByteBuffer.allocate(16)
                                    .putLong(0x1234_5678_90ab_cdefL)
                                    .putLong(0x1234_5678_90ab_cdefL)
                                    .array()));
            final Group tags = row.addGroup("tags");
            tags.addGroup("list").append("element", "a");
            tags.addGroup("list"); // a null element
            final Group event = row.addGroup("events").addGroup("list").addGroup("element");
            event.append("at", int96(BEFORE_1970)).append("net amount", 1234);
            writer.write(row);
            writer.write(new SimpleGroupFactory(schema).newGroup()); // every column is null
        }
        return file;
    }

    @Test
    void decimalsKeepTheirScale() throws IOException {
        final Struct row = read(write()).get(0);
        assertThat(row.get("price")).isEqualTo(new BigDecimal("-1234.56"));
        assertThat(row.get("total")).isEqualTo(new BigDecimal("12345.6789"));
        assertThat(row.get("big")).isEqualTo(new BigDecimal("-1234560000000000000000000000.0000000001"));
        assertThat(row.schema().field("price").schema().name()).isEqualTo(Decimal.LOGICAL_NAME);
    }

    @Test
    void int96BecomesATimestamp() throws IOException {
        final Struct row = read(write()).get(0);
        assertThat(row.schema().field("created_at").schema().name()).isEqualTo(Timestamp.LOGICAL_NAME);
        assertThat(row.get("created_at")).isEqualTo(java.util.Date.from(Instant.ofEpochMilli(MOMENT.toEpochMilli())));
    }

    @Test
    void listsArePlainArrays() throws IOException {
        final Struct row = read(write()).get(0);
        assertThat(row.getArray("tags")).containsExactly("a", null);
        final Struct event = row.<Struct>getArray("events").get(0);
        assertThat(event.get("at")).isEqualTo(java.util.Date.from(BEFORE_1970));
        assertThat(event.get("net_amount")).isEqualTo(new BigDecimal("12.34"));
    }

    @Test
    void columnNamesAreLegalAndDoNotCollide() throws IOException {
        final Struct row = read(write()).get(0);
        assertThat(row.schema().fields()).extracting(org.apache.kafka.connect.data.Field::name)
                .containsExactly("price", "total", "big", "created_at", "order_id_2", "order_id", "day", "ref", "tags",
                        "events");
        assertThat(row.getInt32("order_id_2")).isEqualTo(1);
        assertThat(row.getInt32("order_id")).isEqualTo(2);
    }

    @Test
    void otherTypesAreUnchanged() throws IOException {
        final Struct row = read(write()).get(0);
        assertThat(row.schema().field("day").schema().name()).isEqualTo(Date.LOGICAL_NAME);
        assertThat(row.schema().field("ref").schema().type()).isEqualTo(Schema.Type.STRING);
        assertThat(row.getString("ref")).isEqualTo("12345678-90ab-cdef-1234-567890abcdef");
    }

    @Test
    void nullValuesStayNull() throws IOException {
        final List<Struct> rows = read(write());
        assertThat(rows).hasSize(2);
        assertThat(rows.get(1).schema().fields()).allSatisfy(field -> assertThat(rows.get(1).get(field)).isNull());
    }

    @Test
    void legalNames() {
        assertThat(ConnectAvroReadSupport.legalName("order id")).isEqualTo("order_id");
        assertThat(ConnectAvroReadSupport.legalName("1col")).isEqualTo("_1col");
        assertThat(ConnectAvroReadSupport.legalName("amount(PLN)")).isEqualTo("amount_PLN_");
        assertThat(ConnectAvroReadSupport.legalName("amount_é")).isEqualTo("amount_é");
    }
}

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

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import org.apache.avro.JsonProperties;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;

/**
 * Rewrites the Avro records produced by parquet-avro so that Kafka Connect receives the right values:
 * <ul>
 * <li>every DECIMAL column, whatever its physical type, becomes Avro bytes with the decimal logical type. Without this
 * a decimal stored as INT32 or INT64 arrives without its scale, and one stored as bytes of fixed length cannot be
 * converted.</li>
 * <li>INT96 timestamps, read as 12 bytes, become timestamps with millisecond precision.</li>
 * </ul>
 * Files without these types are passed through unchanged.
 */
@SuppressWarnings({ "PMD.GodClass", "PMD.TooManyMethods" }) // one walk over the schema, one method per kind of type
final class ConnectTypeConverter {

    private static final int KEY_AND_VALUE = 2;
    private static final long JULIAN_DAY_OF_EPOCH = 2_440_588L;
    private static final long MILLIS_PER_DAY = 86_400_000L;
    private static final long NANOS_PER_MILLI = 1_000_000L;

    private final MessageType parquetSchema;
    private Schema sourceSchema;
    private Conversion conversion;

    ConnectTypeConverter(final MessageType parquetSchema) {
        this.parquetSchema = parquetSchema;
    }

    GenericRecord convert(final GenericRecord record) {
        // all records of a file share one schema, so the conversion is prepared once
        if (!record.getSchema().equals(sourceSchema)) {
            sourceSchema = record.getSchema();
            conversion = forGroup(parquetSchema, sourceSchema);
        }
        return conversion == null ? record : (GenericRecord) conversion.apply(record);
    }

    /** A target schema together with the function which converts a value to it. */
    private static final class Conversion {
        private final Schema target;
        private final UnaryOperator<Object> function;

        Conversion(final Schema target, final UnaryOperator<Object> function) {
            this.target = target;
            this.function = function;
        }

        Object apply(final Object value) {
            return value == null ? null : function.apply(value);
        }
    }

    /** Conversion for a field of a record, {@code null} if nothing has to change. */
    private static Conversion forField(final Type type, final Schema schema) {
        final LogicalTypeAnnotation annotation = type.getLogicalTypeAnnotation();
        // a repeated field outside a LIST or MAP group is read as an array of the field type
        if (type.isRepetition(Type.Repetition.REPEATED) && schema.getType() == Schema.Type.ARRAY
                && !(annotation instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation)) {
            return forArray(forValue(type, schema.getElementType()));
        }
        return forValue(type, schema);
    }

    private static Conversion forValue(final Type type, final Schema schema) {
        if (schema.getType() == Schema.Type.UNION) {
            return forUnion(type, schema);
        }
        if (type.isPrimitive()) {
            return forPrimitive(type, schema);
        }
        final GroupType group = type.asGroupType();
        switch (schema.getType()) {
            case RECORD :
                return forGroup(group, schema);
            case ARRAY :
                return forArray(forValue(elementType(group, schema.getElementType()), schema.getElementType()));
            case MAP :
                return forMap(group, schema);
            default :
                return null;
        }
    }

    private static Conversion forUnion(final Type type, final Schema union) {
        final List<Schema> branches = new ArrayList<>(union.getTypes());
        int valueBranch = -1;
        for (int i = 0; i < branches.size(); i++) {
            if (branches.get(i).getType() != Schema.Type.NULL) {
                if (valueBranch >= 0) {
                    return null; // a real union, which Parquet columns do not produce
                }
                valueBranch = i;
            }
        }
        if (valueBranch < 0) {
            return null;
        }
        final Conversion inner = forValue(type, branches.get(valueBranch));
        if (inner == null) {
            return null;
        }
        branches.set(valueBranch, inner.target);
        return new Conversion(Schema.createUnion(branches), inner::apply);
    }

    private static Conversion forPrimitive(final Type type, final Schema schema) {
        final LogicalTypeAnnotation annotation = type.getLogicalTypeAnnotation();
        if (annotation instanceof DecimalLogicalTypeAnnotation) {
            final DecimalLogicalTypeAnnotation decimal = (DecimalLogicalTypeAnnotation) annotation;
            final Schema target = LogicalTypes.decimal(decimal.getPrecision(), decimal.getScale())
                    .addToSchema(Schema.create(Schema.Type.BYTES));
            return new Conversion(target, ConnectTypeConverter::unscaledBytes);
        }
        if (type.asPrimitiveType().getPrimitiveTypeName() == PrimitiveTypeName.INT96
                && schema.getType() == Schema.Type.FIXED) {
            final Schema target = LogicalTypes.timestampMillis().addToSchema(Schema.create(Schema.Type.LONG));
            return new Conversion(target, value -> int96ToEpochMillis(((GenericFixed) value).bytes()));
        }
        return null;
    }

    private static Object unscaledBytes(final Object value) {
        if (value instanceof ByteBuffer) {
            return value;
        }
        if (value instanceof GenericFixed) {
            return ByteBuffer.wrap(((GenericFixed) value).bytes().clone());
        }
        return ByteBuffer.wrap(BigInteger.valueOf(((Number) value).longValue()).toByteArray());
    }

    /** INT96 holds the nanoseconds of the day followed by the Julian day, both little endian. */
    static long int96ToEpochMillis(final byte[] int96) {
        final ByteBuffer buffer = ByteBuffer.wrap(int96).order(ByteOrder.LITTLE_ENDIAN);
        final long nanosOfDay = buffer.getLong();
        final long julianDay = buffer.getInt();
        return (julianDay - JULIAN_DAY_OF_EPOCH) * MILLIS_PER_DAY + Math.floorDiv(nanosOfDay, NANOS_PER_MILLI);
    }

    private static Conversion forGroup(final GroupType group, final Schema schema) {
        final List<Schema.Field> fields = schema.getFields();
        final Conversion[] conversions = new Conversion[fields.size()];
        boolean changed = false;
        for (int i = 0; i < fields.size(); i++) {
            final String name = fields.get(i).name();
            if (group.containsField(name)) {
                conversions[i] = forField(group.getType(name), fields.get(i).schema());
                changed |= conversions[i] != null;
            }
        }
        if (!changed) {
            return null;
        }
        final Schema target = copyRecordSchema(schema, conversions);
        return new Conversion(target, value -> {
            final IndexedRecord source = (IndexedRecord) value;
            final GenericData.Record result = new GenericData.Record(target);
            for (int i = 0; i < conversions.length; i++) {
                result.put(i, conversions[i] == null ? source.get(i) : conversions[i].apply(source.get(i)));
            }
            return result;
        });
    }

    private static Schema copyRecordSchema(final Schema schema, final Conversion... conversions) {
        final List<Schema.Field> fields = new ArrayList<>(conversions.length);
        for (int i = 0; i < conversions.length; i++) {
            final Schema.Field field = schema.getFields().get(i);
            final Schema fieldSchema = conversions[i] == null ? field.schema() : conversions[i].target;
            // a default other than null may not fit a changed type
            final Object defaultValue = conversions[i] == null || JsonProperties.NULL_VALUE.equals(field.defaultVal())
                    ? field.defaultVal()
                    : null;
            final Schema.Field copy = new Schema.Field(field.name(), fieldSchema, field.doc(), defaultValue, // NOPMD
                    field.order());
            field.getObjectProps().forEach(copy::addProp);
            fields.add(copy);
        }
        final Schema result = Schema.createRecord(schema.getName(), schema.getDoc(), schema.getNamespace(),
                schema.isError(), fields);
        schema.getObjectProps().forEach(result::addProp);
        return result;
    }

    /**
     * Finds the Parquet type of the elements of a LIST group. In the standard layout there is a repeated group between
     * the list and its element, in older layouts the repeated field is the element.
     */
    private static Type elementType(final GroupType list, final Schema elementSchema) {
        final Type repeated = list.getType(0);
        if (repeated.isPrimitive() || repeated.asGroupType().getFieldCount() > 1) {
            return repeated;
        }
        final Schema value = nonNull(elementSchema);
        final boolean repeatedIsElement = value.getType() == Schema.Type.RECORD
                && value.getName().equals(repeated.getName());
        return repeatedIsElement ? repeated : repeated.asGroupType().getType(0);
    }

    private static Schema nonNull(final Schema schema) {
        if (schema.getType() == Schema.Type.UNION) {
            return schema.getTypes()
                    .stream()
                    .filter(branch -> branch.getType() != Schema.Type.NULL)
                    .findFirst()
                    .orElse(schema);
        }
        return schema;
    }

    private static Conversion forArray(final Conversion element) {
        if (element == null) {
            return null;
        }
        return new Conversion(Schema.createArray(element.target), value -> {
            final Collection<?> source = (Collection<?>) value;
            final List<Object> result = new ArrayList<>(source.size());
            source.forEach(item -> result.add(element.apply(item)));
            return result;
        });
    }

    private static Conversion forMap(final GroupType group, final Schema schema) {
        final GroupType keyValue = group.getType(0).asGroupType();
        if (keyValue.getFieldCount() < KEY_AND_VALUE) {
            return null;
        }
        final Conversion values = forValue(keyValue.getType(1), schema.getValueType());
        if (values == null) {
            return null;
        }
        return new Conversion(Schema.createMap(values.target), value -> {
            final Map<Object, Object> result = new LinkedHashMap<>();
            ((Map<?, ?>) value).forEach((key, item) -> result.put(key, values.apply(item)));
            return result;
        });
    }
}

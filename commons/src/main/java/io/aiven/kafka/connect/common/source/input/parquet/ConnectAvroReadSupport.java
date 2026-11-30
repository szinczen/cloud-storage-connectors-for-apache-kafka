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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.io.api.RecordMaterializer;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An {@link AvroReadSupport} which builds records using column names that are legal in Avro. Characters other than
 * letters, digits and underscores are replaced with an underscore, and a name which starts with another character gets
 * an underscore in front. The file itself is still read using its own column names.
 */
@SuppressWarnings("PMD.TooManyMethods") // small steps of preparing one schema
final class ConnectAvroReadSupport extends AvroReadSupport<GenericRecord> {

    private static final Logger LOGGER = LoggerFactory.getLogger(ConnectAvroReadSupport.class);

    private static final int INT96_LENGTH = 12;

    private MessageType recordSchema;

    /**
     * Gets the Parquet schema of the records which are produced, with legal Avro names.
     *
     * @return the schema, or {@code null} if reading has not started yet.
     */
    MessageType getRecordSchema() {
        return recordSchema;
    }

    @Override
    public RecordMaterializer<GenericRecord> prepareForRead(final Configuration configuration,
            final Map<String, String> keyValueMetaData, final MessageType fileSchema, final ReadContext readContext) {
        return super.prepareForRead(configuration, keyValueMetaData, fileSchema, prepare(readContext));
    }

    @Override
    public RecordMaterializer<GenericRecord> prepareForRead(final ParquetConfiguration configuration,
            final Map<String, String> keyValueMetaData, final MessageType fileSchema, final ReadContext readContext) {
        return super.prepareForRead(configuration, keyValueMetaData, fileSchema, prepare(readContext));
    }

    private ReadContext prepare(final ReadContext readContext) {
        final MessageType requested = readContext.getRequestedSchema();
        final List<String> renames = new ArrayList<>();
        final List<Type> renamed = renameFields(requested, "", renames);
        if (renames.isEmpty()) {
            recordSchema = requested;
        } else {
            recordSchema = new MessageType(requested.getName(), renamed);
            LOGGER.warn("Column names which are not legal in Avro were changed: {}", renames);
        }
        final MessageType materialized = hideInt96(recordSchema);
        if (materialized.equals(requested)) {
            // nothing to change, so the file is read exactly with its own schema
            return readContext;
        }
        return readContext.getReadSupportMetadata() == null
                ? new ReadContext(materialized)
                : new ReadContext(materialized, readContext.getReadSupportMetadata());
    }

    /**
     * Describes every INT96 column as 12 plain bytes, which is what is read from the file. The flag which parquet-avro
     * has for this is not enough: for a list of structs it uses an internal schema converter which ignores the flag.
     */
    private static MessageType hideInt96(final MessageType schema) {
        return new MessageType(schema.getName(), hideInt96Fields(schema));
    }

    private static List<Type> hideInt96Fields(final GroupType group) {
        final List<Type> result = new ArrayList<>(group.getFieldCount());
        for (final Type field : group.getFields()) {
            if (field.isPrimitive()) {
                result.add(field.asPrimitiveType().getPrimitiveTypeName() == PrimitiveTypeName.INT96
                        ? Types.primitive(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, field.getRepetition())
                                .length(INT96_LENGTH)
                                .named(field.getName())
                        : field);
            } else {
                result.add(field.asGroupType().withNewFields(hideInt96Fields(field.asGroupType())));
            }
        }
        return result;
    }

    private static List<Type> renameFields(final GroupType group, final String path, final List<String> renames) {
        // names which are already legal are reserved first, so that a renamed column cannot take one of them
        final Set<String> used = new HashSet<>();
        for (final Type field : group.getFields()) {
            if (field.getName().equals(legalName(field.getName()))) {
                used.add(field.getName());
            }
        }
        final List<Type> result = new ArrayList<>(group.getFieldCount());
        for (final Type field : group.getFields()) {
            String name = field.getName();
            final String legal = legalName(name);
            if (!legal.equals(name)) {
                String candidate = legal;
                for (int suffix = 2; !used.add(candidate); suffix++) {
                    candidate = legal + "_" + suffix;
                }
                renames.add("'" + path + name + "' -> '" + candidate + "'");
                name = candidate;
            }
            result.add(copy(field, name, path + field.getName() + ".", renames));
        }
        return result;
    }

    /** Returns the field itself unless its name or the name of one of its children has to change. */
    private static Type copy(final Type field, final String name, final String path, final List<String> renames) {
        return field.isPrimitive() ? copyPrimitive(field, name) : copyGroup(field.asGroupType(), name, path, renames);
    }

    private static Type copyPrimitive(final Type field, final String name) {
        if (name.equals(field.getName())) {
            return field;
        }
        return withIdOf(field,
                Types.primitive(field.asPrimitiveType().getPrimitiveTypeName(), field.getRepetition())
                        .length(field.asPrimitiveType().getTypeLength())
                        .as(field.getLogicalTypeAnnotation())
                        .named(name));
    }

    private static Type copyGroup(final GroupType group, final String name, final String path,
            final List<String> renames) {
        final List<Type> children = renameFields(group, path, renames);
        if (name.equals(group.getName()) && children.equals(group.getFields())) {
            return group;
        }
        return withIdOf(group,
                Types.buildGroup(group.getRepetition())
                        .as(group.getLogicalTypeAnnotation())
                        .addFields(children.toArray(new Type[0]))
                        .named(name));
    }

    private static Type withIdOf(final Type source, final Type target) {
        return source.getId() == null ? target : target.withId(source.getId().intValue());
    }

    static String legalName(final String name) {
        final StringBuilder result = new StringBuilder(name.length() + 1);
        for (int i = 0; i < name.length(); i++) {
            final char character = name.charAt(i);
            result.append(Character.isLetterOrDigit(character) || character == '_' ? character : '_');
        }
        if (result.length() == 0 || !(Character.isLetter(result.charAt(0)) || result.charAt(0) == '_')) {
            result.insert(0, '_');
        }
        return result.toString();
    }
}

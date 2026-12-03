/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.lance;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.lance.config.LanceOptions;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;

import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class LanceSinkObjectReuseITCase {

    @Test
    void appendRetainsNestedValuesWhenInputIsReused(@TempDir Path directory) throws Exception {
        String path = directory.resolve("append").toString();
        RowType nestedType = RowType.of(new LogicalType[] {new BigIntType()}, new String[] {"n"});
        RowType rowType =
                RowType.of(
                        new LogicalType[] {new BigIntType(), nestedType},
                        new String[] {"id", "payload"});
        LanceOptions options = LanceOptions.builder().path(path).writeBatchSize(3).build();
        LanceSink sink = new LanceSink(options, rowType);
        sink.open(new Configuration());
        try {
            GenericRowData payload = GenericRowData.of(10L);
            GenericRowData row = GenericRowData.of(1L, payload);
            sink.invoke(row, null);
            row.setField(0, 2L);
            payload.setField(0, 20L);
            sink.invoke(row, null);
            sink.flush();
        } finally {
            sink.close();
        }

        try (Dataset dataset = Dataset.open().uri(path).build()) {
            assertThat(dataset.countRows()).isEqualTo(2);
            assertThat(dataset.countRows("id = 1 AND payload.n = 10")).isEqualTo(1);
            assertThat(dataset.countRows("id = 2 AND payload.n = 20")).isEqualTo(1);
        }
    }

    @Test
    void upsertRetainsKeyAndKindWhenInputIsReused(@TempDir Path directory) throws Exception {
        String path = directory.resolve("upsert").toString();
        RowType rowType = RowType.of(new LogicalType[] {new BigIntType()}, new String[] {"id"});
        LanceOptions options = LanceOptions.builder().path(path).build();
        LanceUpsertSink sink = new LanceUpsertSink(options, rowType, List.of("id"), new int[] {0});
        sink.open(new Configuration());
        try {
            GenericRowData row = GenericRowData.of(1L);
            sink.invoke(row, null);
            row.setRowKind(RowKind.DELETE);
            row.setField(0, 2L);
            sink.invoke(row, null);
            row.setRowKind(RowKind.UPDATE_AFTER);
            row.setField(0, 3L);
            sink.invoke(row, null);
            sink.flush();
        } finally {
            sink.close();
        }

        try (Dataset dataset = Dataset.open().uri(path).build()) {
            assertThat(dataset.countRows()).isEqualTo(2);
            assertThat(dataset.countRows("id = 1")).isEqualTo(1);
            assertThat(dataset.countRows("id = 3")).isEqualTo(1);
        }
    }

    @Test
    void deleteAcceptsARowWithoutTrailingPayload(@TempDir Path directory) throws Exception {
        String path = directory.resolve("short-delete").toString();
        RowType rowType =
                RowType.of(
                        new LogicalType[] {new BigIntType(), new BigIntType()},
                        new String[] {"id", "payload"});
        LanceOptions options = LanceOptions.builder().path(path).build();
        writeRows(options, rowType, GenericRowData.of(1L, 10L), GenericRowData.of(2L, 20L));
        LanceUpsertSink sink = new LanceUpsertSink(options, rowType, List.of("id"), new int[] {0});
        sink.open(new Configuration());
        try {
            sink.invoke(GenericRowData.ofKind(RowKind.DELETE, 1L), null);
            sink.flush();
        } finally {
            sink.close();
        }

        try (Dataset dataset = Dataset.open().uri(path).build()) {
            assertThat(dataset.countRows()).isEqualTo(1);
            assertThat(dataset.countRows("id = 2 AND payload = 20")).isEqualTo(1);
        }
    }

    @Test
    void deleteRetainsMutableCompositeKey(@TempDir Path directory) throws Exception {
        String path = directory.resolve("composite-delete").toString();
        RowType rowType =
                RowType.of(
                        new LogicalType[] {new BigIntType(), new BigIntType(), new VarCharType()},
                        new String[] {"payload", "id", "code"});
        LanceOptions options = LanceOptions.builder().path(path).build();
        writeRows(
                options,
                rowType,
                GenericRowData.of(10L, 1L, StringData.fromString("a")),
                GenericRowData.of(20L, 1L, StringData.fromString("b")),
                GenericRowData.of(30L, 2L, StringData.fromString("a")));
        LanceUpsertSink sink =
                new LanceUpsertSink(options, rowType, List.of("code", "id"), new int[] {2, 1});
        sink.open(new Configuration());
        try {
            byte[] code = {'a'};
            GenericRowData row =
                    GenericRowData.ofKind(RowKind.DELETE, null, 1L, StringData.fromBytes(code));
            sink.invoke(row, null);
            code[0] = 'b';
            sink.flush();
        } finally {
            sink.close();
        }

        try (Dataset dataset = Dataset.open().uri(path).build()) {
            assertThat(dataset.countRows()).isEqualTo(2);
            assertThat(dataset.countRows("id = 1 AND code = 'b'")).isEqualTo(1);
            assertThat(dataset.countRows("id = 2 AND code = 'a'")).isEqualTo(1);
        }
    }

    private static void writeRows(LanceOptions options, RowType rowType, GenericRowData... rows)
            throws Exception {
        LanceSink sink = new LanceSink(options, rowType);
        sink.open(new Configuration());
        try {
            for (GenericRowData row : rows) {
                sink.invoke(row, null);
            }
            sink.flush();
        } finally {
            sink.close();
        }
    }
}

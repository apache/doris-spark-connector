// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.apache.doris.spark.client.write;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.doris.spark.config.DorisConfig;
import org.apache.doris.spark.config.DorisOptions;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class StreamLoadProcessorTest {

    private static DorisConfig createArrowTestConfig() throws Exception {
        Map<String, String> values = new HashMap<>();
        values.put(DorisOptions.DORIS_FENODES.getName(), "127.0.0.1:8030");
        values.put(DorisOptions.DORIS_TABLE_IDENTIFIER.getName(), "test_db.test_tbl");
        values.put(DorisOptions.DORIS_USER.getName(), "root");
        values.put(DorisOptions.DORIS_PASSWORD.getName(), "");
        values.put(DorisOptions.STREAM_LOAD_PROP_PREFIX + "format", "arrow");
        return DorisConfig.fromMap(values, false);
    }

    private static StructType createSchema() {
        return DataTypes.createStructType(
                new StructField[] {
                    DataTypes.createStructField("id", DataTypes.IntegerType, false),
                    DataTypes.createStructField("cnt", DataTypes.LongType, true),
                    DataTypes.createStructField("score", DataTypes.DoubleType, true),
                    DataTypes.createStructField("name", DataTypes.StringType, true)
                });
    }

    @Test
    public void toArrowFormatClosesAllocatorAndProducesValidStream() throws Exception {
        final List<RootAllocator> allocators = new ArrayList<>();
        TrackingStreamLoadProcessor processor =
                new TrackingStreamLoadProcessor(createArrowTestConfig(), createSchema(), allocators);
        try {
            List<InternalRow> rows =
                    Arrays.<InternalRow>asList(
                            new GenericInternalRow(
                                    new Object[] {
                                        1, 100L, 12.5d, UTF8String.fromString("alpha")
                                    }),
                            new GenericInternalRow(
                                    new Object[] {2, null, null, null}),
                            new GenericInternalRow(
                                    new Object[] {
                                        3, -42L, 0.25d, UTF8String.fromString("doris-arrow")
                                    }));

            byte[] lastBytes = null;
            for (int i = 0; i < 20; i++) {
                lastBytes = processor.toArrowFormat(rows);
            }

            Assert.assertEquals(20, allocators.size());
            for (RootAllocator allocator : allocators) {
                Assert.assertEquals(0L, allocator.getAllocatedMemory());
                assertAllocatorClosed(allocator);
            }

            Assert.assertNotNull(lastBytes);
            try (RootAllocator readAllocator = new RootAllocator(Integer.MAX_VALUE);
                    ArrowStreamReader reader =
                            new ArrowStreamReader(
                                    new ByteArrayInputStream(lastBytes), readAllocator)) {
                Assert.assertTrue(reader.loadNextBatch());
                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                Assert.assertEquals(3, root.getRowCount());

                IntVector idVec = (IntVector) root.getVector("id");
                BigIntVector cntVec = (BigIntVector) root.getVector("cnt");
                Float8Vector scoreVec = (Float8Vector) root.getVector("score");
                VarCharVector nameVec = (VarCharVector) root.getVector("name");

                Assert.assertEquals(1, idVec.get(0));
                Assert.assertEquals(100L, cntVec.get(0));
                Assert.assertEquals(12.5d, scoreVec.get(0), 0.0d);
                Assert.assertEquals("alpha", new String(nameVec.get(0), StandardCharsets.UTF_8));

                Assert.assertEquals(2, idVec.get(1));
                Assert.assertTrue(cntVec.isNull(1));
                Assert.assertTrue(scoreVec.isNull(1));
                Assert.assertTrue(nameVec.isNull(1));

                Assert.assertEquals(3, idVec.get(2));
                Assert.assertEquals(-42L, cntVec.get(2));
                Assert.assertEquals(0.25d, scoreVec.get(2), 0.0d);
                Assert.assertEquals(
                        "doris-arrow", new String(nameVec.get(2), StandardCharsets.UTF_8));

                Assert.assertFalse(reader.loadNextBatch());
            }
        } finally {
            processor.close();
        }
    }

    @Test
    public void toArrowFormatClosesAllocatorOnWriteFailure() throws Exception {
        final List<RootAllocator> allocators = new ArrayList<>();
        StructType schema =
                DataTypes.createStructType(
                        new StructField[] {
                            DataTypes.createStructField("id", DataTypes.IntegerType, false)
                        });
        TrackingStreamLoadProcessor processor =
                new TrackingStreamLoadProcessor(createArrowTestConfig(), schema, allocators);
        try {
            List<InternalRow> badRows =
                    Arrays.<InternalRow>asList(
                            new GenericInternalRow(
                                    new Object[] {UTF8String.fromString("not-an-int")}));
            try {
                processor.toArrowFormat(badRows);
                Assert.fail("Expected ClassCastException when writing String to IntegerType");
            } catch (ClassCastException expected) {
                // Expected type mismatch inside DorisArrowWriter.write
            }

            Assert.assertEquals(1, allocators.size());
            Assert.assertEquals(0L, allocators.get(0).getAllocatedMemory());
            assertAllocatorClosed(allocators.get(0));
        } finally {
            processor.close();
        }
    }

    private static void assertAllocatorClosed(RootAllocator allocator) {
        try {
            allocator.buffer(8);
            Assert.fail("Expected closed RootAllocator to reject allocation");
        } catch (IllegalStateException expected) {
            // Arrow BaseAllocator throws IllegalStateException once closed
        }
    }

    private static final class TrackingStreamLoadProcessor extends StreamLoadProcessor {

        private final List<RootAllocator> createdAllocators;

        private TrackingStreamLoadProcessor(
                DorisConfig config, StructType schema, List<RootAllocator> createdAllocators)
                throws Exception {
            super(config, schema);
            this.createdAllocators = createdAllocators;
        }

        @Override
        RootAllocator createArrowAllocator() {
            RootAllocator allocator = super.createArrowAllocator();
            createdAllocators.add(allocator);
            return allocator;
        }
    }
}

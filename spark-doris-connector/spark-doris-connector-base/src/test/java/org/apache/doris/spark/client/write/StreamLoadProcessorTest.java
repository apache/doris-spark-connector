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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.spark.client.write;

import org.apache.doris.spark.config.DorisConfig;
import org.apache.doris.spark.exception.StreamLoadException;
import org.apache.doris.spark.util.HttpUtil;

import mockit.Mock;
import mockit.MockUp;
import org.apache.http.HttpVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.InputStreamEntity;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.message.BasicHttpResponse;
import org.apache.http.util.EntityUtils;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.GZIPInputStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class StreamLoadProcessorTest {
    private final Map<String, String> options = new HashMap<>();
    private final List<HttpPut> attempts = new CopyOnWriteArrayList<>();
    private final List<String> bodies = new CopyOnWriteArrayList<>();
    private final List<String> stateQueries = new CopyOnWriteArrayList<>();
    private String loadState = "UNKNOWN";
    private StreamLoadProcessor writer;
    private Loader loader = this::success;

    private interface Loader {
        CloseableHttpResponse execute(HttpPut request) throws IOException;
    }

    private static class Reply extends BasicHttpResponse implements CloseableHttpResponse {
        Reply(String json) {
            super(HttpVersion.HTTP_1_1, 200, "OK");
            setEntity(new StringEntity(json, ContentType.APPLICATION_JSON));
        }

        @Override
        public void close() {}
    }

    @Before
    public void setUp() {
        options.put("fenodes", "localhost:8030");
        options.put("table.identifier", "db.tbl");
        options.put("user", "test");
        options.put("password", "");
        options.put("sink.net.buffer.size", "3");
        options.put("sink.request.timeout.ms", "3000");

        new MockUp<HttpUtil>() {
            @Mock
            public boolean tryHttpConnection(String host) {
                return true;
            }
        };
        new MockUp<CloseableHttpClient>() {
            @Mock
            public CloseableHttpResponse execute(HttpUriRequest request) throws IOException {
                if (request instanceof HttpGet) {
                    stateQueries.add(request.getURI().toString());
                    return new Reply("{\"code\":0,\"data\":\"" + loadState + "\"}");
                }
                HttpPut put = (HttpPut) request;
                attempts.add(put);
                return loader.execute(put);
            }
        };
    }

    private void openWriter() throws Exception {
        StructType schema = new StructType().add("x", DataTypes.IntegerType).add("y", DataTypes.IntegerType);
        writer = new StreamLoadProcessor(DorisConfig.fromMap(options, false), schema) {
            private int sequence;

            @Override
            protected String generateStreamLoadLabel() {
                return "batch-" + ++sequence;
            }
        };
    }

    @After
    public void closeWriter() throws IOException {
        if (writer != null) {
            writer.close();
        }
    }

    private static InternalRow row(int x) {
        return new GenericInternalRow(new Object[]{x, x + 1});
    }

    private static String label(HttpPut put) {
        return put.getFirstHeader("label").getValue();
    }

    private void readBody(HttpPut put) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        put.getEntity().writeTo(out);
        byte[] bytes = out.toByteArray();
        if (put.getEntity().getContentEncoding() != null) {
            bytes = EntityUtils.toByteArray(new InputStreamEntity(new GZIPInputStream(new ByteArrayInputStream(bytes))));
        }
        bodies.add(new String(bytes, StandardCharsets.UTF_8));
    }

    private Reply success(HttpPut put) throws IOException {
        readBody(put);
        return new Reply("{\"Status\":\"Success\",\"Label\":\"" + label(put) + "\",\"Message\":\"OK\",\"TxnId\":42}");
    }

    private Reply duplicate(String label, String state) {
        return new Reply("{\"Status\":\"Label Already Exists\",\"Label\":\"" + label
                + "\",\"ExistingJobStatus\":\"" + state + "\",\"Message\":\"duplicate\"}");
    }

    private Reply loseResponse(HttpPut put) throws IOException {
        readBody(put);
        throw new SocketTimeoutException("response lost after EOF");
    }

    @Test(timeout = 15000)
    public void firstCsvRowUsesConfiguredSeparatorBeforeOpeningRequest() throws Exception {
        for (String separator : Arrays.asList(null, ",", "\\x01")) {
            if (separator != null) {
                options.put("sink.properties.column_separator", separator);
                options.put("sink.properties.line_delimiter", "\\x02");
                options.put("sink.auto-redirect", "false");
                options.put("benodes", "localhost:8040");
            }
            openWriter();
            writer.load(row(1));
            writer.load(row(3));
            writer.stop();
            writer.close();
        }
        assertEquals(Arrays.asList("1\t2\n3\t4", "1,2\u00023,4", "1\u00012\u00023\u00014"), bodies);
        for (HttpPut request : attempts) {
            assertEquals(3000, request.getConfig().getSocketTimeout());
            assertTrue(request.getConfig().getConnectTimeout() > 0);
            assertTrue(request.getConfig().getConnectionRequestTimeout() > 0);
        }
    }

    @Test(timeout = 10000)
    public void uncompressedJsonRowsCanSpanManyBufferWraps() throws Exception {
        options.put("sink.properties.format", "json");
        options.put("sink.properties.compress_type", "plain");
        options.put("sink.net.buffer.size", "5");
        openWriter();
        writer.load(row(1));
        writer.load(row(3));
        writer.stop();
        assertEquals(Arrays.asList("{\"x\":1,\"y\":2}\n{\"x\":3,\"y\":4}"), bodies);
        assertEquals("true", attempts.get(0).getFirstHeader("read_json_by_line").getValue());
    }

    @Test(timeout = 10000)
    public void serializationFailureDoesNotOpenOrFinishAPartialRequest() throws Exception {
        openWriter();
        InternalRow invalid = new GenericInternalRow(new Object[0]);
        assertThrows(IndexOutOfBoundsException.class, () -> writer.load(invalid));
        assertNull(writer.stop());
        assertTrue(attempts.isEmpty());

        CountDownLatch started = new CountDownLatch(1);
        Semaphore release = new Semaphore(0);
        AtomicBoolean exited = new AtomicBoolean();
        loader = put -> {
            put.setCancellable(() -> {
                release.release();
                return true;
            });
            started.countDown();
            release.acquireUninterruptibly();
            try {
                return success(put);
            } catch (IOException aborted) {
                throw new InterruptedIOException("late failure from the cancelled attempt");
            } finally {
                exited.set(true);
            }
        };
        writer.load(row(1));
        assertTrue(started.await(3, TimeUnit.SECONDS));
        assertThrows(IndexOutOfBoundsException.class, () -> writer.load(invalid));
        writer.abortBatch();
        assertTrue(attempts.get(0).isAborted());
        assertTrue(exited.get());
        assertTrue(bodies.isEmpty());
        assertFalse(Thread.currentThread().isInterrupted());

        loader = this::success;
        writer.resetBatchCount();
        writer.load(row(1));
        writer.load(row(3));
        writer.stop();
        assertEquals(Arrays.asList("1\t2\n3\t4"), bodies);
        assertFalse(Thread.currentThread().isInterrupted());
    }

    @Test(timeout = 10000)
    public void stuckWorkerBoundsWritesAndPermanentlyStopsReplay() throws Exception {
        options.put("sink.request.timeout.ms", "150");
        openWriter();
        CountDownLatch started = new CountDownLatch(1);
        Semaphore release = new Semaphore(0);
        loader = put -> {
            started.countDown();
            release.acquireUninterruptibly();
            throw new IOException("stuck request released");
        };
        try {
            writer.load(row(1)); // fills the three-byte pipe
            assertTrue(started.await(3, TimeUnit.SECONDS));
            assertThrows(SocketTimeoutException.class, () -> writer.load(row(3)));
            IOException error = assertThrows(IOException.class, writer::abortBatch);
            assertTrue(error.getMessage().contains("did not terminate"));
            assertTrue(attempts.get(0).isAborted());
            writer.resetBatchCount();
            assertThrows(IOException.class, () -> writer.load(row(1)));
            assertEquals(1, attempts.size());
        } finally {
            release.release();
        }
    }

    @Test(timeout = 10000)
    public void abortDoesNotConsumeSparkCancellation() throws Exception {
        openWriter();
        CountDownLatch started = new CountDownLatch(1);
        Semaphore release = new Semaphore(0);
        loader = put -> {
            started.countDown();
            release.acquireUninterruptibly();
            throw new IOException("cancelled");
        };
        try {
            writer.load(row(1));
            assertTrue(started.await(3, TimeUnit.SECONDS));
            Thread.currentThread().interrupt();
            IOException failure = assertThrows(IOException.class, writer::abortBatch);
            assertTrue(failure.getCause() instanceof InterruptedException);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted(); // clear this test's interrupt before returning to JUnit
            release.release();
        }
    }

    @Test(timeout = 10000)
    public void earlyHttpFailureWakesProducerWithoutInterruptingIt() throws Exception {
        options.put("sink.net.buffer.size", "1");
        openWriter();
        loader = put -> {
            throw new IOException("BE closed connection");
        };
        IOException failure = assertThrows(IOException.class, () -> writer.load(row(1)));
        assertEquals("BE closed connection", failure.getCause().getMessage());
        assertFalse(Thread.currentThread().isInterrupted());
    }

    @Test(timeout = 10000)
    public void timedOutResponseIsReconciledBeforeReplaying() throws Exception {
        options.put("sink.request.timeout.ms", "500");
        openWriter();
        loadState = "VISIBLE";
        CountDownLatch started = new CountDownLatch(1);
        loader = put -> {
            started.countDown();
            readBody(put);
            try {
                new CountDownLatch(1).await();
                throw new AssertionError("unreachable");
            } catch (InterruptedException e) {
                throw new InterruptedIOException("response timed out");
            }
        };
        writer.load(row(1));
        assertTrue(started.await(3, TimeUnit.SECONDS));
        writer.stop();
        assertTrue(attempts.get(0).isAborted());
        assertEquals(Arrays.asList("http://localhost:8030/api/db/get_load_state?label=batch-1"), stateQueries);
        loader = this::success;
        writer.resetBatchCount();
        writer.load(row(3));
        writer.stop();
        assertEquals("batch-2", label(attempts.get(1)));
        assertEquals(Arrays.asList("1\t2", "3\t4"), bodies);
    }

    @Test(timeout = 10000)
    public void onlyFinishedDuplicateOfUnconfirmedBatchIsSuccess() throws Exception {
        options.put("sink.net.buffer.size", "1");
        openWriter();
        loader = this::loseResponse;
        writer.load(row(1));
        assertThrows(IOException.class, writer::stop);
        assertEquals(1, stateQueries.size());

        for (Reply reply : Arrays.asList(duplicate("batch-1", "RUNNING"), duplicate("other", "FINISHED"))) {
            writer.abortBatch();
            writer.resetBatchCount();
            loader = put -> reply;
            assertThrows(StreamLoadException.class, () -> writer.load(row(1)));
        }
        writer.abortBatch();
        writer.resetBatchCount();
        loader = put -> duplicate(label(put), "FINISHED");
        writer.load(row(1)); // server rejects the duplicate without reading the request body
        writer.stop();
        assertEquals(4, attempts.size());
        for (HttpPut attempt : attempts) {
            assertEquals("batch-1", label(attempt));
        }
        assertEquals(Arrays.asList("1\t2"), bodies);
        writer.resetBatchCount();
        assertThrows(StreamLoadException.class, () -> writer.load(row(3)));
        assertEquals("batch-2", label(attempts.get(4)));
    }

    @Test(timeout = 10000)
    public void groupCommitDoesNotReplayAnUnknownOutcome() throws Exception {
        options.put("sink.properties.group_commit", "sync_mode");
        openWriter();
        loader = this::loseResponse;
        writer.load(row(1));
        assertThrows(IOException.class, writer::stop);
        assertThrows(IOException.class, writer::abortBatch);
        assertThrows(IOException.class, () -> writer.load(row(1)));
        assertNull(attempts.get(0).getFirstHeader("label"));
        assertEquals(1, attempts.size());
        assertTrue(stateQueries.isEmpty());
    }

    @Test(timeout = 10000)
    public void twoPhaseCommitRequiresAnActualTransaction() throws Exception {
        options.put("sink.enable-2pc", "true");
        options.put("sink.net.buffer.size", "1");
        openWriter();
        writer.load(row(1));
        assertEquals("42", writer.stop());
        writer.resetBatchCount();
        loader = this::loseResponse;
        writer.load(row(3));
        assertThrows(IOException.class, writer::stop);
        writer.abortBatch();
        writer.resetBatchCount();
        loader = put -> duplicate(label(put), "FINISHED");
        assertThrows(StreamLoadException.class, () -> writer.load(row(3)));
        assertTrue(stateQueries.isEmpty());
    }
}

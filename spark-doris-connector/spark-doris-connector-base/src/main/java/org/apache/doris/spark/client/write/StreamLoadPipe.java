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

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.util.concurrent.TimeUnit;

/**
 * Bounded request body shared by one Spark writer and one HTTP worker. Only finish() signals
 * EOF. Closing an unfinished body must fail the upload, not turn a prefix into a valid batch.
 */
final class StreamLoadPipe extends InputStream {
    private final byte[] buffer;
    private final long timeoutNanos;
    private int head;
    private int size;
    private boolean finished;
    private boolean closed;
    private boolean eof;

    StreamLoadPipe(int capacity, int timeoutMs) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Stream load buffer size must be positive");
        }
        buffer = new byte[capacity];
        timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    }

    /** Returns false if the worker received a response or failed before consuming the body. */
    synchronized boolean write(byte[] data) throws InterruptedException, SocketTimeoutException {
        int offset = 0;
        while (offset < data.length && !closed) {
            if (size == buffer.length) {
                // SO_TIMEOUT does not bound socket writes. Don't wait forever for a stalled reader.
                long deadline = System.nanoTime() + timeoutNanos;
                while (size == buffer.length && !closed) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        throw new SocketTimeoutException("Timed out waiting for stream load buffer space");
                    }
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                }
                continue;
            }
            int tail = (int) (((long) head + size) % buffer.length);
            int n = Math.min(data.length - offset, Math.min(buffer.length - tail, buffer.length - size));
            System.arraycopy(data, offset, buffer, tail, n);
            if (size == 0) {
                notifyAll();
            }
            size += n;
            offset += n;
        }
        return !closed;
    }

    synchronized void finish() {
        finished = true;
        notifyAll();
    }

    synchronized boolean reachedEof() {
        return eof;
    }

    @Override
    public synchronized int read(byte[] data, int offset, int length) throws IOException {
        if (offset < 0 || length < 0 || offset > data.length - length) {
            throw new IndexOutOfBoundsException();
        }
        if (length == 0) {
            return 0;
        }
        while (size == 0 && !finished && !closed) {
            try {
                wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Stream load reader interrupted");
            }
        }
        if (closed) {
            throw new IOException("Stream load body closed");
        }
        if (size == 0) {
            eof = true;
            return -1;
        }
        int n = Math.min(length, Math.min(size, buffer.length - head));
        System.arraycopy(buffer, head, data, offset, n);
        if (size == buffer.length) {
            notifyAll();
        }
        head = (head + n) % buffer.length;
        size -= n;
        return n;
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        return read(one, 0, 1) == -1 ? -1 : one[0] & 0xff;
    }

    @Override
    public synchronized void close() {
        closed = true;
        notifyAll();
    }
}

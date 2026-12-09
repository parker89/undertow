/*
 * JBoss, Home of Professional Open Source.
 * Copyright 2026 Red Hat, Inc., and individual contributors
 * as indicated by the @author tags.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package io.undertow.conduits;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.undertow.testutils.category.UnitTest;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.xnio.XnioIoThread;
import org.xnio.XnioWorker;
import org.xnio.channels.StreamSinkChannel;
import org.xnio.conduits.ReadReadyHandler;
import org.xnio.conduits.StreamSourceConduit;

/**
 * Tests the read registration state machine of {@link LazyReadSuspendConduit} against a fake socket conduit.
 */
@Category(UnitTest.class)
public class LazyReadSuspendConduitTestCase {

    private FakeSocketConduit socket;
    private LazyReadSuspendConduit conduit;
    private RecordingHandler upstream;

    @Before
    public void setup() {
        socket = new FakeSocketConduit();
        conduit = new LazyReadSuspendConduit(socket);
        upstream = new RecordingHandler();
        conduit.setReadReadyHandler(upstream);
    }

    @Test
    public void testFirstResumeRegistersSocket() {
        Assert.assertFalse(conduit.isReadResumed());
        conduit.resumeReads();
        Assert.assertTrue(conduit.isReadResumed());
        Assert.assertTrue(socket.resumed);
        Assert.assertEquals(1, socket.resumeCalls);
    }

    @Test
    public void testSuspendThenResumeDoesNotTouchSocket() {
        conduit.resumeReads();
        for (int i = 0; i < 10; i++) {
            conduit.suspendReads();
            Assert.assertFalse(conduit.isReadResumed());
            conduit.resumeReads();
            Assert.assertTrue(conduit.isReadResumed());
        }
        Assert.assertTrue(socket.resumed);
        Assert.assertEquals(1, socket.resumeCalls);
        Assert.assertEquals(0, socket.suspendCalls);
    }

    @Test
    public void testReadReadyWhileResumedIsForwarded() {
        conduit.resumeReads();
        socket.fireReadReady();
        Assert.assertEquals(1, upstream.readReady.get());
        Assert.assertTrue(socket.resumed);
    }

    @Test
    public void testReadReadyWhileSuspendedDeregistersSocket() {
        conduit.resumeReads();
        conduit.suspendReads();
        socket.fireReadReady();
        Assert.assertEquals("must not notify a suspended listener", 0, upstream.readReady.get());
        Assert.assertFalse("socket should be deregistered", socket.resumed);
        Assert.assertEquals(1, socket.suspendCalls);

        // the selector would report it again, but it is no longer registered
        conduit.resumeReads();
        Assert.assertTrue(socket.resumed);
        Assert.assertEquals(2, socket.resumeCalls);
        socket.fireReadReady();
        Assert.assertEquals(1, upstream.readReady.get());
    }

    @Test
    public void testResumeWhileSuspendedAndUnregistered() {
        conduit.resumeReads();
        conduit.suspendReads();
        socket.fireReadReady();
        Assert.assertFalse(socket.resumed);
        conduit.suspendReads();
        Assert.assertEquals(1, socket.suspendCalls);
        conduit.resumeReads();
        conduit.resumeReads();
        Assert.assertEquals(2, socket.resumeCalls);
    }

    @Test
    public void testWakeupWhileRegistered() {
        conduit.resumeReads();
        conduit.suspendReads();
        conduit.wakeupReads();
        Assert.assertTrue(conduit.isReadResumed());
        Assert.assertEquals(1, socket.wakeupCalls);
        Assert.assertEquals(1, socket.resumeCalls);
        Assert.assertEquals(1, upstream.readReady.get());
    }

    @Test
    public void testWakeupWhileUnregistered() {
        conduit.resumeReads();
        conduit.suspendReads();
        socket.fireReadReady();
        Assert.assertFalse(socket.resumed);
        conduit.wakeupReads();
        Assert.assertTrue(socket.resumed);
        Assert.assertEquals(1, socket.wakeupCalls);
        Assert.assertEquals("wakeup resumes the socket itself", 1, socket.resumeCalls);
        Assert.assertEquals(1, upstream.readReady.get());
    }

    @Test
    public void testTerminationIsForwarded() {
        socket.handler.forceTermination();
        socket.handler.terminated();
        Assert.assertEquals(1, upstream.forceTermination.get());
        Assert.assertEquals(1, upstream.terminated.get());
    }

    @Test
    public void testInstallsWhenSocketAlreadyResumed() {
        FakeSocketConduit resumedSocket = new FakeSocketConduit();
        resumedSocket.resumeReads();
        LazyReadSuspendConduit lazy = new LazyReadSuspendConduit(resumedSocket);
        Assert.assertTrue(lazy.isReadResumed());
        lazy.suspendReads();
        lazy.resumeReads();
        Assert.assertEquals(1, resumedSocket.resumeCalls);
    }

    /**
     * Races an IO thread delivering read events against a worker suspending and resuming, and checks that the
     * worker's final resume always leaves the socket registered.
     */
    @Test
    public void testConcurrentReadReadyAndResume() throws Exception {
        for (int round = 0; round < 2000; round++) {
            FakeSocketConduit socket = new FakeSocketConduit();
            LazyReadSuspendConduit conduit = new LazyReadSuspendConduit(socket);
            conduit.setReadReadyHandler(new RecordingHandler());
            conduit.resumeReads();
            conduit.suspendReads();

            CountDownLatch start = new CountDownLatch(1);
            AtomicBoolean done = new AtomicBoolean();
            Thread io = new Thread(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    return;
                }
                while (!done.get()) {
                    if (socket.isReadResumed()) {
                        socket.fireReadReady();
                    }
                }
            });
            io.start();
            start.countDown();
            for (int i = 0; i < 20; i++) {
                conduit.resumeReads();
                conduit.suspendReads();
            }
            conduit.resumeReads();
            done.set(true);
            io.join(TimeUnit.SECONDS.toMillis(10));
            Assert.assertTrue(conduit.isReadResumed());
            Assert.assertTrue("socket must be registered after the final resume (round " + round + ")", socket.isReadResumed());
        }
    }

    private static final class RecordingHandler implements ReadReadyHandler {
        final AtomicInteger readReady = new AtomicInteger();
        final AtomicInteger forceTermination = new AtomicInteger();
        final AtomicInteger terminated = new AtomicInteger();

        @Override
        public void readReady() {
            readReady.incrementAndGet();
        }

        @Override
        public void forceTermination() {
            forceTermination.incrementAndGet();
        }

        @Override
        public void terminated() {
            terminated.incrementAndGet();
        }
    }

    /**
     * Stands in for the socket conduit. {@code resumed} plays the role of the selector registration, and
     * {@link #wakeupReads()} delivers a read event right away like the IO thread eventually would.
     */
    private static final class FakeSocketConduit implements StreamSourceConduit {
        volatile boolean resumed;
        volatile ReadReadyHandler handler;
        int resumeCalls;
        int suspendCalls;
        int wakeupCalls;

        void fireReadReady() {
            handler.readReady();
        }

        @Override
        public synchronized void resumeReads() {
            resumeCalls++;
            resumed = true;
        }

        @Override
        public synchronized void suspendReads() {
            suspendCalls++;
            resumed = false;
        }

        @Override
        public void wakeupReads() {
            synchronized (this) {
                wakeupCalls++;
                resumed = true;
            }
            fireReadReady();
        }

        @Override
        public boolean isReadResumed() {
            return resumed;
        }

        @Override
        public void setReadReadyHandler(ReadReadyHandler handler) {
            this.handler = handler;
        }

        @Override
        public long transferTo(long position, long count, FileChannel target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long transferTo(long count, ByteBuffer throughBuffer, StreamSinkChannel target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int read(ByteBuffer dst) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long read(ByteBuffer[] dsts, int offs, int len) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void terminateReads() {
        }

        @Override
        public boolean isReadShutdown() {
            return false;
        }

        @Override
        public void awaitReadable() {
        }

        @Override
        public void awaitReadable(long time, TimeUnit timeUnit) {
        }

        @Override
        public XnioIoThread getReadThread() {
            return null;
        }

        @Override
        public XnioWorker getWorker() {
            return null;
        }
    }
}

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

import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;

import org.xnio.StreamConnection;
import org.xnio.conduits.AbstractStreamSourceConduit;
import org.xnio.conduits.ConduitStreamSourceChannel;
import org.xnio.conduits.ReadReadyHandler;
import org.xnio.conduits.StreamSourceConduit;

/**
 * A source conduit that makes read suspension lazy. It is meant to sit directly on top of the socket conduit, below
 * any TLS or HTTP conduits.
 * <p>
 * {@link #suspendReads()} only records that the layers above no longer want read notifications, and the socket stays
 * registered for reads. If bytes arrive while reads are logically suspended, the IO thread deregisters the socket at
 * that point, which needs no selector wakeup because it already runs on the IO thread. A later {@link #resumeReads()}
 * does nothing at the socket level while the socket is still registered, and only re-registers it (waking the selector
 * if called from another thread) when the IO thread actually deregistered it.
 * <p>
 * The HTTP/1.1 server suspends reads when a request is dispatched and resumes them when the exchange completes, often
 * from a worker thread. For clients that wait for the response before sending the next request, nothing arrives in
 * between, so with this conduit that pair costs two atomic operations instead of two selector registration changes
 * and a cross-thread selector wakeup.
 * <p>
 * The selector is level triggered, so data that arrives while logically suspended is reported again once reads are
 * resumed.
 */
public final class LazyReadSuspendConduit extends AbstractStreamSourceConduit<StreamSourceConduit> {

    /**
     * The layers above want read notifications.
     */
    private static final int RESUMED = 1;

    /**
     * Reads are resumed on the next conduit, so the socket is registered with the selector.
     */
    private static final int ARMED = 1 << 1;

    private static final AtomicIntegerFieldUpdater<LazyReadSuspendConduit> stateUpdater =
            AtomicIntegerFieldUpdater.newUpdater(LazyReadSuspendConduit.class, "state");

    @SuppressWarnings("unused") // accessed via stateUpdater
    private volatile int state;

    /**
     * Orders changes to the next conduit's registration, which can be made by the IO thread and by worker threads.
     */
    private final Object armLock = new Object();

    private volatile ReadReadyHandler handler;

    LazyReadSuspendConduit(StreamSourceConduit next) {
        super(next);
        if (next.isReadResumed()) {
            state = RESUMED | ARMED;
        }
        next.setReadReadyHandler(new LazyReadReadyHandler());
    }

    /**
     * Installs a {@link LazyReadSuspendConduit} as the source conduit of the given connection. This must be done
     * before any other conduits or channels are layered on top of the connection's source channel.
     */
    public static void install(StreamConnection connection) {
        ConduitStreamSourceChannel channel = connection.getSourceChannel();
        StreamSourceConduit current = channel.getConduit();
        if (!(current instanceof LazyReadSuspendConduit)) {
            LazyReadSuspendConduit conduit = new LazyReadSuspendConduit(current);
            // The channel only registers its ready handler with the conduit it was created with, and we just took
            // that conduit's handler over, so point ours at the channel. Layers such as TLS replace it later.
            conduit.setReadReadyHandler(new ReadReadyHandler.ChannelListenerHandler<>(channel));
            channel.setConduit(conduit);
        }
    }

    @Override
    public void setReadReadyHandler(ReadReadyHandler handler) {
        this.handler = handler;
    }

    @Override
    public boolean isReadResumed() {
        return (state & RESUMED) != 0;
    }

    @Override
    public void suspendReads() {
        int old;
        do {
            old = state;
            if ((old & RESUMED) == 0) {
                return;
            }
        } while (!stateUpdater.compareAndSet(this, old, old & ~RESUMED));
    }

    @Override
    public void resumeReads() {
        if ((setResumed() & ARMED) == 0) {
            arm(false);
        }
    }

    @Override
    public void wakeupReads() {
        setResumed();
        arm(true);
    }

    /**
     * Sets the {@link #RESUMED} bit and returns the previous state.
     */
    private int setResumed() {
        int old;
        do {
            old = state;
            if ((old & RESUMED) != 0) {
                return old;
            }
        } while (!stateUpdater.compareAndSet(this, old, old | RESUMED));
        return old;
    }

    private void arm(boolean wakeup) {
        synchronized (armLock) {
            int old;
            do {
                old = state;
                if ((old & RESUMED) == 0) {
                    // suspended again before we got here
                    return;
                }
            } while ((old & ARMED) == 0 && !stateUpdater.compareAndSet(this, old, old | ARMED));
            if (wakeup) {
                // also resumes reads on the next conduit
                next.wakeupReads();
            } else if ((old & ARMED) == 0) {
                next.resumeReads();
            }
        }
    }

    private final class LazyReadReadyHandler implements ReadReadyHandler {

        @Override
        public void readReady() {
            if (stateUpdater.compareAndSet(LazyReadSuspendConduit.this, ARMED, 0)) {
                // Bytes arrived (or the peer closed) but nobody above wants them yet. Deregister now; we are on the
                // IO thread so this needs no wakeup. The next resumeReads() re-registers and the selector reports
                // the pending data again.
                synchronized (armLock) {
                    if ((state & ARMED) == 0) {
                        next.suspendReads();
                    }
                }
                return;
            }
            ReadReadyHandler handler = LazyReadSuspendConduit.this.handler;
            if (handler != null && isReadResumed()) {
                handler.readReady();
            }
        }

        @Override
        public void forceTermination() {
            ReadReadyHandler handler = LazyReadSuspendConduit.this.handler;
            if (handler != null) {
                handler.forceTermination();
            }
        }

        @Override
        public void terminated() {
            ReadReadyHandler handler = LazyReadSuspendConduit.this.handler;
            if (handler != null) {
                handler.terminated();
            }
        }
    }
}

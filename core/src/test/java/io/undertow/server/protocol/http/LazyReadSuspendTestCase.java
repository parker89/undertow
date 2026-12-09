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

package io.undertow.server.protocol.http;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;

import io.undertow.Undertow;
import io.undertow.UndertowOptions;
import io.undertow.conduits.LazyReadSuspendConduit;
import io.undertow.server.AbstractServerConnection;
import io.undertow.server.HttpHandler;
import io.undertow.testutils.DefaultServer;
import io.undertow.util.Headers;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.xnio.StreamConnection;
import org.xnio.conduits.AbstractSourceConduit;
import org.xnio.ssl.SslConnection;

/**
 * Exercises the HTTP/1.1 server with {@link UndertowOptions#LAZY_READ_SUSPEND} at its default (enabled) and disabled,
 * over plain text and TLS, focusing on the cases where data arrives while reads are suspended: pipelined requests,
 * request bodies that arrive slowly while a worker blocks reading them, and clients that close mid request.
 */
@RunWith(Parameterized.class)
public class LazyReadSuspendTestCase {

    @Parameterized.Parameters(name = "tls={0},disabled={1}")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] {{false, false}, {true, false}, {false, true}, {true, true}});
    }

    private final boolean tls;
    private final boolean disabled;
    private Undertow server;
    private int port;
    private SSLContext clientContext;
    private volatile Boolean installed;

    public LazyReadSuspendTestCase(boolean tls, boolean disabled) {
        this.tls = tls;
        this.disabled = disabled;
    }

    @Before
    public void startServer() {
        // dispatch and read the body with blocking IO, so reads are suspended while the request is handled
        HttpHandler blocking = exchange -> {
            installed = isLazyReadSuspendInstalled(((AbstractServerConnection) exchange.getConnection()).getChannel());
            exchange.startBlocking();
            byte[] body = exchange.getInputStream().readAllBytes();
            String response = "received " + body.length;
            exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "text/plain");
            exchange.getResponseHeaders().put(Headers.CONTENT_LENGTH, response.length());
            exchange.getOutputStream().write(response.getBytes(StandardCharsets.US_ASCII));
        };
        Undertow.Builder builder = Undertow.builder()
                .setIoThreads(2)
                .setWorkerThreads(8)
                .setHandler(exchange -> exchange.dispatch(blocking));
        if (disabled) {
            builder.setServerOption(UndertowOptions.LAZY_READ_SUSPEND, false);
        }
        if (tls) {
            builder.addHttpsListener(0, "localhost", DefaultServer.getServerSslContext());
            clientContext = DefaultServer.createClientSslContext();
        } else {
            builder.addHttpListener(0, "localhost");
        }
        server = builder.build();
        server.start();
        port = ((InetSocketAddress) server.getListenerInfo().get(0).getAddress()).getPort();
    }

    @After
    public void stopServer() {
        server.stop();
    }

    @Test
    public void testKeepAliveRequests() throws IOException {
        try (Socket socket = connect()) {
            OutputStream out = socket.getOutputStream();
            InputStream in = new BufferedInputStream(socket.getInputStream());
            for (int i = 0; i < 200; i++) {
                write(out, request(i));
                Assert.assertEquals("received " + i, readResponse(in));
            }
        }
        Assert.assertEquals("LazyReadSuspendConduit installed", !disabled, installed);
    }

    @Test
    public void testPipelinedRequests() throws IOException {
        for (int i = 0; i < 50; i++) {
            try (Socket socket = connect()) {
                OutputStream out = socket.getOutputStream();
                InputStream in = new BufferedInputStream(socket.getInputStream());
                write(out, request(100) + request(5000) + request(0));
                Assert.assertEquals("received 100", readResponse(in));
                Assert.assertEquals("received 5000", readResponse(in));
                Assert.assertEquals("received 0", readResponse(in));
                // still usable afterwards
                write(out, request(10));
                Assert.assertEquals("received 10", readResponse(in));
            }
        }
    }

    @Test
    public void testNextRequestSentBeforeResponse() throws Exception {
        for (int i = 0; i < 50; i++) {
            try (Socket socket = connect()) {
                OutputStream out = socket.getOutputStream();
                InputStream in = new BufferedInputStream(socket.getInputStream());
                write(out, request(100));
                Thread.sleep(1);
                write(out, request(200));
                Assert.assertEquals("received 100", readResponse(in));
                Assert.assertEquals("received 200", readResponse(in));
            }
        }
    }

    @Test
    public void testSlowRequestBody() throws Exception {
        try (Socket socket = connect()) {
            OutputStream out = socket.getOutputStream();
            InputStream in = new BufferedInputStream(socket.getInputStream());
            for (int round = 0; round < 3; round++) {
                int length = 40_000;
                write(out, "POST /slow HTTP/1.1\r\nHost: localhost\r\nContent-Length: " + length + "\r\n\r\n");
                byte[] chunk = new byte[length / 10];
                for (int i = 0; i < 10; i++) {
                    Thread.sleep(20);
                    out.write(chunk);
                    out.flush();
                }
                Assert.assertEquals("received " + length, readResponse(in));
                write(out, request(10));
                Assert.assertEquals("received 10", readResponse(in));
            }
        }
    }

    @Test
    public void testIdleConnectionReuse() throws Exception {
        try (Socket socket = connect()) {
            OutputStream out = socket.getOutputStream();
            InputStream in = new BufferedInputStream(socket.getInputStream());
            for (int i = 0; i < 3; i++) {
                write(out, request(50));
                Assert.assertEquals("received 50", readResponse(in));
                Thread.sleep(300);
            }
        }
    }

    @Test
    public void testClientClosesMidRequest() throws Exception {
        for (int i = 0; i < 200; i++) {
            Socket socket = connect();
            write(socket.getOutputStream(), request(100));
            socket.close();
        }
        // the server still works
        testKeepAliveRequests();
    }

    @Test
    public void testConcurrentConnections() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(16);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int c = 0; c < 16; c++) {
                futures.add(executor.submit(() -> {
                    try (Socket socket = connect()) {
                        OutputStream out = socket.getOutputStream();
                        InputStream in = new BufferedInputStream(socket.getInputStream());
                        for (int i = 0; i < 300; i++) {
                            write(out, request(i % 64));
                            Assert.assertEquals("received " + (i % 64), readResponse(in));
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                future.get(60, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Checks that the connection's socket level source conduit is a {@link LazyReadSuspendConduit}, looking through the
     * TLS connection and the conduits layered on top.
     */
    private static boolean isLazyReadSuspendInstalled(StreamConnection connection) {
        try {
            if (connection instanceof SslConnection) {
                connection = (StreamConnection) field(connection.getClass(), "delegate").get(connection);
            }
            Object conduit = connection.getSourceChannel().getConduit();
            while (conduit instanceof AbstractSourceConduit) {
                if (conduit instanceof LazyReadSuspendConduit) {
                    return true;
                }
                conduit = field(conduit.getClass(), "next").get(conduit);
            }
            return false;
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static Field field(Class<?> type, String name) throws NoSuchFieldException {
        for (Class<?> c = type; c != null; c = c.getSuperclass()) {
            try {
                Field field = c.getDeclaredField(name);
                field.setAccessible(true);
                return field;
            } catch (NoSuchFieldException e) {
                // keep looking
            }
        }
        throw new NoSuchFieldException(name);
    }

    private Socket connect() throws IOException {
        Socket socket;
        if (tls) {
            SSLSocket sslSocket = (SSLSocket) clientContext.getSocketFactory().createSocket("localhost", port);
            sslSocket.startHandshake();
            socket = sslSocket;
        } else {
            socket = new Socket("localhost", port);
        }
        socket.setTcpNoDelay(true);
        socket.setSoTimeout(10_000);
        return socket;
    }

    private static String request(int bodyLength) {
        return "POST /test HTTP/1.1\r\nHost: localhost\r\nContent-Length: " + bodyLength + "\r\n\r\n" + "y".repeat(bodyLength);
    }

    private static void write(OutputStream out, String data) throws IOException {
        out.write(data.getBytes(StandardCharsets.US_ASCII));
        out.flush();
    }

    private static String readResponse(InputStream in) throws IOException {
        String status = readLine(in);
        Assert.assertTrue(status, status.startsWith("HTTP/1.1 200"));
        int contentLength = -1;
        String line;
        while (!(line = readLine(in)).isEmpty()) {
            if (line.regionMatches(true, 0, "Content-Length:", 0, 15)) {
                contentLength = Integer.parseInt(line.substring(15).trim());
            }
        }
        Assert.assertTrue("no content length", contentLength >= 0);
        return new String(in.readNBytes(contentLength), StandardCharsets.US_ASCII);
    }

    private static String readLine(InputStream in) throws IOException {
        StringBuilder line = new StringBuilder();
        while (true) {
            int c = in.read();
            if (c == -1) {
                throw new IOException("unexpected EOF");
            } else if (c == '\n') {
                return line.toString();
            } else if (c != '\r') {
                line.append((char) c);
            }
        }
    }
}

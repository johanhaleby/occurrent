/*
 * Copyright 2026 Johan Haleby
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.occurrent.broker.rabbitmq.blocking;

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A TCP proxy between a client and the broker container. While {@link #withholdBrokerBytes()} is in effect the bytes the
 * broker sends are buffered instead of forwarded, so the broker performs a call and the client never sees the reply,
 * and {@link #releaseBrokerBytes()} forwards what was buffered, in order. Bytes the client sends are always forwarded.
 * This is the broker that keeps the connection open and answers late (issue #1676), which a client-side fake that
 * throws without calling the broker cannot be.
 */
public final class RabbitMqWithholdingProxy implements AutoCloseable {

    private final ServerSocket server;
    private final URI upstream;
    private final Object lock = new Object();
    private final List<Pipe> pipes = new CopyOnWriteArrayList<>();
    private volatile boolean closed;
    private boolean withholding;

    private RabbitMqWithholdingProxy(URI upstream) throws IOException {
        this.upstream = upstream;
        this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        Thread acceptor = new Thread(this::acceptLoop, "withholding-proxy-acceptor");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    /**
     * A proxy in front of the broker {@link RabbitMqTestSupport#amqpUrl()} points at.
     */
    public static RabbitMqWithholdingProxy start() throws Exception {
        return new RabbitMqWithholdingProxy(new URI(RabbitMqTestSupport.amqpUrl()));
    }

    /**
     * A connection through this proxy with the given {@code channelRpcTimeout}, with automatic recovery and the default
     * heartbeat, as the other tests build theirs.
     */
    public Connection newConnection(int channelRpcTimeoutMillis, boolean checkRpcResponseType) throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        String[] credentials = upstream.getUserInfo() == null ? new String[]{"guest", "guest"} : upstream.getUserInfo().split(":", 2);
        factory.setHost(server.getInetAddress().getHostAddress());
        factory.setPort(server.getLocalPort());
        factory.setUsername(credentials[0]);
        factory.setPassword(credentials.length > 1 ? credentials[1] : "guest");
        factory.setChannelRpcTimeout(channelRpcTimeoutMillis);
        factory.setChannelShouldCheckRpcResponseType(checkRpcResponseType);
        factory.setAutomaticRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(500);
        return factory.newConnection();
    }

    /**
     * From now on the bytes the broker sends are held back.
     */
    public void withholdBrokerBytes() {
        synchronized (lock) {
            withholding = true;
        }
    }

    /**
     * Forwards the held back bytes in the order the broker sent them and goes back to forwarding at once.
     */
    public void releaseBrokerBytes() throws IOException {
        synchronized (lock) {
            for (Pipe pipe : pipes) {
                pipe.flushHeld();
            }
            withholding = false;
        }
    }

    /**
     * How many bytes are held back right now, so a test can tell that a reply really was withheld.
     */
    public int heldBytes() {
        synchronized (lock) {
            return pipes.stream().mapToInt(pipe -> pipe.held.size()).sum();
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        server.close();
        for (Pipe pipe : pipes) {
            pipe.close();
        }
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket client = server.accept();
                Socket broker = new Socket(upstream.getHost(), upstream.getPort());
                Pipe pipe = new Pipe(client, broker);
                pipes.add(pipe);
                pipe.start();
            } catch (IOException e) {
                return;
            }
        }
    }

    private final class Pipe {
        private final Socket client;
        private final Socket broker;
        private final ByteArrayOutputStream held = new ByteArrayOutputStream();

        private Pipe(Socket client, Socket broker) {
            this.client = client;
            this.broker = broker;
        }

        void start() {
            daemon("withholding-proxy-up", () -> copy(client, broker, false));
            daemon("withholding-proxy-down", () -> copy(broker, client, true));
        }

        private void copy(Socket from, Socket to, boolean fromBroker) {
            byte[] buffer = new byte[8192];
            try {
                InputStream in = from.getInputStream();
                OutputStream out = to.getOutputStream();
                int read;
                while ((read = in.read(buffer)) != -1) {
                    if (fromBroker) {
                        synchronized (lock) {
                            if (withholding) {
                                held.write(buffer, 0, read);
                                continue;
                            }
                            out.write(buffer, 0, read);
                            out.flush();
                        }
                    } else {
                        out.write(buffer, 0, read);
                        out.flush();
                    }
                }
            } catch (IOException endsThePipe) {
                // The connection was closed on one side
            } finally {
                close();
            }
        }

        void flushHeld() throws IOException {
            if (held.size() > 0 && !client.isClosed()) {
                client.getOutputStream().write(held.toByteArray());
                client.getOutputStream().flush();
            }
            held.reset();
        }

        void close() {
            try {
                client.close();
            } catch (IOException ignored) {
                // Closing
            }
            try {
                broker.close();
            } catch (IOException ignored) {
                // Closing
            }
        }
    }

    private static void daemon(String name, Runnable body) {
        Thread thread = new Thread(body, name);
        thread.setDaemon(true);
        thread.start();
    }
}

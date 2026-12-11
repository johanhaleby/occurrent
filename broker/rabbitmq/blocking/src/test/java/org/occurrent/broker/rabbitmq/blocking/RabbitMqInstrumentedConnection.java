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

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ShutdownListener;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

/**
 * A {@link Connection} in front of a real one that hands out {@link RecordedChannel}s, so a test can count and park
 * the calls of {@code openChannel()}, fail them, and see what happened to each channel the source opened. Public,
 * like {@link RabbitMqTestSupport}, since the tests of the domain source use it too.
 * <p>
 * Only {@code openChannel()} is intercepted. The proxy implements {@link Connection} and nothing else, so it is not
 * the client's {@code AutorecoveringConnection} and a source built on it does not follow that connection's recoveries.
 * The channels it hands out keep every interface of the real channel, so they are still {@code Recoverable}.
 */
public final class RabbitMqInstrumentedConnection {

    private final Connection delegate;
    private final Connection proxy;
    private final AtomicInteger openChannelCalls = new AtomicInteger();
    private final AtomicInteger failuresLeft = new AtomicInteger();
    private final List<RecordedChannel> channels = new CopyOnWriteArrayList<>();
    private final List<String> events = new CopyOnWriteArrayList<>();
    private volatile CountDownLatch parkUntil;
    private volatile Consumer<RecordedChannel> onChannel = channel -> {
    };

    private RabbitMqInstrumentedConnection(Connection delegate) {
        this.delegate = delegate;
        this.proxy = (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class}, this::invoke);
    }

    public static RabbitMqInstrumentedConnection around(Connection connection) {
        return new RabbitMqInstrumentedConnection(connection);
    }

    /**
     * The connection to give the builder.
     */
    public Connection connection() {
        return proxy;
    }

    /**
     * How many calls of {@code openChannel()} have been entered, whether they returned, threw or are still parked.
     */
    public int openChannelCalls() {
        return openChannelCalls.get();
    }

    /**
     * The channels handed out so far, in the order they were opened.
     */
    public List<RecordedChannel> channels() {
        return List.copyOf(channels);
    }

    public RecordedChannel channel(int index) {
        return channels.get(index);
    }

    /**
     * What happened, in order: {@code enter:N} when the Nth call of {@code openChannel()} started, {@code opened:N}
     * when the Nth channel was handed out and {@code closed:N} when its {@code close()} was called.
     */
    public List<String> events() {
        return List.copyOf(events);
    }

    /**
     * Makes the next {@code times} calls of {@code openChannel()} throw an {@link IOException} instead of opening a
     * channel. The default strategy treats the resulting {@link RabbitMqSourceException} as transient.
     */
    public RabbitMqInstrumentedConnection failNextOpenChannelCalls(int times) {
        failuresLeft.set(times);
        return this;
    }

    /**
     * Parks every call of {@code openChannel()} on {@code release}, after it was counted, until the test counts the
     * latch down.
     */
    public RabbitMqInstrumentedConnection parkOpenChannelUntil(CountDownLatch release) {
        this.parkUntil = release;
        return this;
    }

    /**
     * Runs {@code configure} on each channel right after it was opened and before it is handed out, to make it fail.
     */
    public RabbitMqInstrumentedConnection onChannelOpened(Consumer<RecordedChannel> configure) {
        this.onChannel = configure;
        return this;
    }

    private Object invoke(Object ignored, Method method, Object[] args) throws Throwable {
        if (method.getName().equals("openChannel") && method.getParameterCount() == 0) {
            return openChannel();
        }
        return call(delegate, method, args, proxy);
    }

    private Optional<Channel> openChannel() throws Exception {
        int call = openChannelCalls.incrementAndGet();
        events.add("enter:" + call);
        CountDownLatch park = parkUntil;
        if (park != null) {
            park.await();
        }
        if (failuresLeft.getAndUpdate(left -> Math.max(0, left - 1)) > 0) {
            throw new IOException("expected, simulates a failing openChannel(), call " + call);
        }
        Optional<Channel> opened = delegate.openChannel();
        if (opened.isEmpty()) {
            return opened;
        }
        RecordedChannel recorded;
        synchronized (channels) {
            recorded = new RecordedChannel(opened.get(), channels.size() + 1, events);
            onChannel.accept(recorded);
            channels.add(recorded);
        }
        events.add("opened:" + recorded.number());
        return Optional.of(recorded.channel());
    }

    private static Object call(Object target, Method method, Object[] args, Object self) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return switch (method.getName()) {
                case "equals" -> self == args[0];
                case "hashCode" -> System.identityHashCode(self);
                default -> "instrumented " + target;
            };
        }
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /**
     * One channel the source opened, in front of the real one. Calls go to the real channel unless the test made that
     * method fail, which throws without calling the real channel, so a channel whose {@code close()} was made to fail
     * stays open.
     */
    public static final class RecordedChannel {

        private final Channel delegate;
        private final Channel proxy;
        private final int number;
        private final List<String> events;
        private final List<String> calls = new CopyOnWriteArrayList<>();
        private final Map<String, Throwable> failures = new ConcurrentHashMap<>();
        private final Map<String, CountDownLatch> holdBacks = new ConcurrentHashMap<>();
        private final List<Long> acknowledgedTags = new CopyOnWriteArrayList<>();
        private final AtomicInteger shutdownListenersRegistered = new AtomicInteger();
        private final AtomicInteger shutdownListenersRun = new AtomicInteger();
        private volatile UnaryOperator<com.rabbitmq.client.Consumer> consumerWrapper = UnaryOperator.identity();

        private RecordedChannel(Channel delegate, int number, List<String> events) {
            this.delegate = delegate;
            this.number = number;
            this.events = events;
            this.proxy = (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), allInterfacesOf(delegate.getClass()), handler());
        }

        private InvocationHandler handler() {
            return (self, method, args) -> {
                String name = method.getName();
                if (method.getDeclaringClass() == Object.class) {
                    return call(delegate, method, args, self);
                }
                calls.add(name);
                if (name.equals("close")) {
                    events.add("closed:" + number);
                }
                Throwable failure = failures.get(name);
                if (failure != null) {
                    throw failure;
                }
                CountDownLatch holdBack = holdBacks.get(name);
                if (holdBack != null && !holdBack.await(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("expected the test to release the held back " + name + " on " + this + " within 30 seconds");
                }
                if (name.equals("addShutdownListener")) {
                    ShutdownListener listener = (ShutdownListener) args[0];
                    shutdownListenersRegistered.incrementAndGet();
                    args = new Object[]{(ShutdownListener) signal -> {
                        try {
                            listener.shutdownCompleted(signal);
                        } finally {
                            shutdownListenersRun.incrementAndGet();
                        }
                    }};
                }
                if (name.equals("basicConsume") && args != null) {
                    args = args.clone();
                    for (int i = 0; i < args.length; i++) {
                        if (args[i] instanceof com.rabbitmq.client.Consumer consumer) {
                            args[i] = consumerWrapper.apply(consumer);
                        }
                    }
                }
                if (name.equals("basicAck")) {
                    acknowledgedTags.add((Long) args[0]);
                }
                return call(delegate, method, args, self);
            };
        }

        /**
         * The channel the source got.
         */
        public Channel channel() {
            return proxy;
        }

        /**
         * The real channel, for a test that makes the broker close it.
         */
        public Channel delegate() {
            return delegate;
        }

        /**
         * 1 for the first channel the connection handed out.
         */
        public int number() {
            return number;
        }

        /**
         * Makes {@code method} throw {@code failure} instead of calling the real channel.
         */
        public RecordedChannel failing(String method, Throwable failure) {
            failures.put(method, failure);
            return this;
        }

        /**
         * Registers what {@code wrap} returns in place of every consumer the source passes to {@code basicConsume}, so a
         * test can see when the client has called that consumer back.
         */
        public RecordedChannel wrappingConsumers(UnaryOperator<com.rabbitmq.client.Consumer> wrap) {
            consumerWrapper = wrap;
            return this;
        }

        /**
         * Makes every call to {@code method} wait, before it reaches the real channel, until {@code release} has been
         * counted down. Lets a test break the channel while a call such as {@code basicConsume} is not in flight, since the
         * client queues a call made after a broken RPC behind it and never answers it.
         */
        public RecordedChannel holdingBack(String method, CountDownLatch release) {
            holdBacks.put(method, release);
            return this;
        }

        /**
         * How many times {@code method} was called on this channel, whether it threw or not.
         */
        public long calls(String method) {
            return calls.stream().filter(method::equals).count();
        }

        public List<Long> acknowledgedTags() {
            return List.copyOf(acknowledgedTags);
        }

        /**
         * {@code true} once every shutdown listener registered on this channel has returned from the first close
         * signal it was given.
         */
        public boolean allShutdownListenersHaveRun() {
            return shutdownListenersRegistered.get() > 0 && shutdownListenersRun.get() >= shutdownListenersRegistered.get();
        }

        @Override
        public String toString() {
            return "RecordedChannel#" + number;
        }

        private static Class<?>[] allInterfacesOf(Class<?> type) {
            Set<Class<?>> interfaces = new LinkedHashSet<>();
            for (Class<?> current = type; current != null; current = current.getSuperclass()) {
                collect(current, interfaces);
            }
            return new ArrayList<>(interfaces).toArray(new Class<?>[0]);
        }

        private static void collect(Class<?> type, Set<Class<?>> into) {
            for (Class<?> anInterface : type.getInterfaces()) {
                if (into.add(anInterface)) {
                    collect(anInterface, into);
                }
            }
        }
    }
}

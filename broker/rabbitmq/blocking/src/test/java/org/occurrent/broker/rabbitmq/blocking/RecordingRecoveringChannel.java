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

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.mockito.Mockito.mock;

/**
 * A fake of the client's own recovering channel, reached through a {@link Proxy} that wraps it the way a
 * {@code Connection} wrapper for metrics or tracing wraps the client's channels. Like {@code AutorecoveringChannel} it
 * keeps a record of every consumer registered on it and deletes that record on {@code basicCancel}, also when the
 * channel is closed and the cancel itself then fails. {@link #recover()} registers every recorded consumer again and
 * calls it back with a delivery, as topology recovery does, and only afterwards does
 * {@link #signalConsumersOfTheClosedChannel()} call {@code handleShutdownSignal} on the consumers of the channel that
 * closed, as the client's dispatcher for the closed channel may.
 * <p>
 * Every call this records, together with the shutdown and the recovery, goes to {@link #events()} in the order it
 * happened.
 */
public final class RecordingRecoveringChannel {

    private static final Duration WAIT = Duration.ofSeconds(5);

    private final Channel channel;
    private final Channel wrapper;
    private final Map<String, Consumer> recorded = new LinkedHashMap<>();
    private final Map<String, Consumer> onOpenChannel = new LinkedHashMap<>();
    private final Map<String, Consumer> onClosedChannel = new LinkedHashMap<>();
    private final List<Registration> registrations = new CopyOnWriteArrayList<>();
    private final List<ShutdownListener> shutdownListeners = new CopyOnWriteArrayList<>();
    private final List<String> events = new CopyOnWriteArrayList<>();
    private final List<Long> acknowledged = new CopyOnWriteArrayList<>();
    private final AtomicLong deliveryTags = new AtomicLong();
    private final ShutdownSignalException connectionDropped = new ShutdownSignalException(true, false, null, mock(Connection.class));
    private volatile boolean open = true;
    private int consumerTags;

    public record Registration(String tag, Consumer consumer) {
    }

    private RecordingRecoveringChannel(boolean wrapperPassesCancelOn) {
        channel = (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[]{Channel.class}, this::invoke);
        wrapper = (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[]{Channel.class},
                delegatingTo(channel, wrapperPassesCancelOn));
    }

    /**
     * A wrapper that passes every call on.
     */
    public static RecordingRecoveringChannel wrappedPassingEverythingOn() {
        return new RecordingRecoveringChannel(true);
    }

    /**
     * A wrapper that passes every call on except {@code basicCancel}, which it drops.
     */
    public static RecordingRecoveringChannel wrappedDroppingBasicCancel() {
        return new RecordingRecoveringChannel(false);
    }

    /**
     * The wrapper to build a source with.
     */
    public Channel wrapper() {
        return wrapper;
    }

    public List<String> events() {
        return List.copyOf(events);
    }

    public List<Long> acknowledged() {
        return List.copyOf(acknowledged);
    }

    public List<Registration> registrations() {
        return List.copyOf(registrations);
    }

    /**
     * Closes the channel and calls its shutdown listeners, the way the client does before a recovery starts.
     */
    public void shutDown() {
        synchronized (this) {
            open = false;
            onClosedChannel.putAll(onOpenChannel);
            onOpenChannel.clear();
        }
        events.add("shutdown");
        shutdownListeners.forEach(listener -> listener.shutdownCompleted(connectionDropped));
    }

    /**
     * Opens the channel again and registers every consumer the channel still has a record of, calling each back with a
     * delivery. Returns the delivery tags sent.
     */
    public List<Long> recover() throws Exception {
        List<Map.Entry<String, Consumer>> toRecover;
        synchronized (this) {
            events.add("recovery");
            deliveryTags.set(0);
            open = true;
            toRecover = new ArrayList<>(recorded.entrySet());
            toRecover.forEach(entry -> onOpenChannel.put(entry.getKey(), entry.getValue()));
        }
        List<Long> sent = new ArrayList<>();
        for (Map.Entry<String, Consumer> entry : toRecover) {
            entry.getValue().handleConsumeOk(entry.getKey());
            sent.add(deliver(entry.getKey(), entry.getValue(), "redelivered-to-" + entry.getKey()));
        }
        return sent;
    }

    public void signalConsumersOfTheClosedChannel() {
        List<Map.Entry<String, Consumer>> toSignal;
        synchronized (this) {
            toSignal = new ArrayList<>(onClosedChannel.entrySet());
            onClosedChannel.clear();
        }
        toSignal.forEach(entry -> entry.getValue().handleShutdownSignal(entry.getKey(), connectionDropped));
    }

    /**
     * Calls {@code registration}'s consumer back with a delivery carrying a CloudEvent with {@code id}, and returns its
     * delivery tag.
     */
    public long deliver(Registration registration, String id) throws Exception {
        return deliver(registration.tag(), registration.consumer(), id);
    }

    private long deliver(String tag, Consumer consumer, String id) throws Exception {
        long deliveryTag = deliveryTags.incrementAndGet();
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("t")
                .build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        consumer.handleDelivery(tag, new Envelope(deliveryTag, false, "exchange", "routingKey"), properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
        return deliveryTag;
    }

    /**
     * Waits up to five seconds for {@code condition} and answers whether it held, without throwing, so the assertion
     * after it is what fails.
     */
    public static boolean waitUntil(BooleanSupplier condition) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return condition.getAsBoolean();
            }
        }
        return true;
    }

    private Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        switch (method.getName()) {
            case "isOpen":
                return open;
            case "addShutdownListener":
                shutdownListeners.add((ShutdownListener) args[0]);
                return null;
            case "removeShutdownListener":
                shutdownListeners.remove((ShutdownListener) args[0]);
                return null;
            case "basicConsume":
                if (args.length != 3) {
                    throw new UnsupportedOperationException("basicConsume with " + args.length + " arguments");
                }
                return basicConsume((Consumer) args[2]);
            case "basicCancel":
                basicCancel((String) args[0]);
                return null;
            case "basicAck":
                acknowledged.add((Long) args[0]);
                return null;
            case "close":
            case "abort":
                events.add("close");
                open = false;
                return null;
            case "equals":
                return proxy == args[0];
            case "hashCode":
                return System.identityHashCode(proxy);
            case "toString":
                return "RecordingRecoveringChannel";
            default:
                return defaultValue(method.getReturnType());
        }
    }

    private String basicConsume(Consumer consumer) {
        String tag;
        synchronized (this) {
            tag = "amq.ctag-" + ++consumerTags;
            recorded.put(tag, consumer);
            onOpenChannel.put(tag, consumer);
        }
        registrations.add(new Registration(tag, consumer));
        events.add("consume:" + tag);
        consumer.handleConsumeOk(tag);
        return tag;
    }

    // Deletes the record first, as AutorecoveringChannel does, so a cancel on a closed channel still takes the consumer
    // out of the next recovery
    private void basicCancel(String tag) {
        Consumer consumer;
        synchronized (this) {
            events.add("cancel:" + tag);
            recorded.remove(tag);
            if (!open) {
                throw new AlreadyClosedException(connectionDropped);
            }
            consumer = onOpenChannel.remove(tag);
        }
        if (consumer != null) {
            consumer.handleCancelOk(tag);
        }
    }

    private static InvocationHandler delegatingTo(Channel delegate, boolean passesCancelOn) {
        return (proxy, method, args) -> {
            if (!passesCancelOn && method.getName().equals("basicCancel")) {
                return null;
            }
            if (method.getName().equals("equals")) {
                return proxy == args[0];
            }
            if (method.getName().equals("hashCode")) {
                return System.identityHashCode(proxy);
            }
            try {
                return method.invoke(delegate, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        };
    }

    private static Object defaultValue(Class<?> type) {
        if (type == boolean.class) {
            return false;
        } else if (type == int.class) {
            return 0;
        } else if (type == long.class) {
            return 0L;
        } else if (type.isPrimitive() && type != void.class) {
            throw new UnsupportedOperationException("no default for " + type);
        }
        return null;
    }
}

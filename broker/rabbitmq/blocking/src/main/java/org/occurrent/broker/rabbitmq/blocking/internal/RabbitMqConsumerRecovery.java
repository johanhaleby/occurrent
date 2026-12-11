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

package org.occurrent.broker.rabbitmq.blocking.internal;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.CancelCallback;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import static java.util.Objects.requireNonNull;

/**
 * Registers and cancels the consumer of {@code RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource}.
 * <p>
 * On a connection that is {@link Recoverable}, every consumer a source registers is called back from one channel
 * instance only. When that channel shuts down, {@link #channelShutDown(Channel)} cancels every consumer the source
 * registered on it, from a shutdown listener the client calls before a recovery starts. On the client's own
 * {@code AutorecoveringChannel} that cancel removes the client's record of the consumer even though the channel is
 * closed, so no recovery registers the consumer again. The source registers a new consumer once the channel is open
 * again.
 * <p>
 * On a connection that isn't {@code Recoverable} the source can't tell when a recovery ends, so it does what 0.34.0
 * did. It doesn't cancel its consumer and lets the client recover it, and the client may then call that consumer back
 * from the closed channel and from the recovered one, see {@link #attachTo(Connection, Channel)}.
 * <p>
 * The client calls a connection's {@link RecoveryListener#handleRecoveryStarted(Recoverable)}, then recovers its
 * channels, then its topology, and only then calls {@link RecoveryListener#handleRecovery(Recoverable)}. Topology
 * recovery registers every consumer the client has a record of, so one the source registered on the recovered channel
 * before that step would be registered a second time with the same tag. {@link #consume(Channel, Consume)} and
 * {@link #cancelRetired(Channel)} therefore do nothing from the start of a recovery to its end.
 * <p>
 * No thread that reads the frames of a live connection waits for a call this class makes to the client. The lock is
 * held only while this class updates its own fields, never across a call to the channel.
 * <p>
 * On the client's own {@code AutorecoveringChannel}, {@link #consume(Channel, Consume)} registers the consumer on the
 * channel underneath it, {@code getDelegate()}. The client never records that consumer, so no recovery registers it
 * again, and the recovery listener never waits for it.
 * <p>
 * Any other channel on a {@code Recoverable} connection, a {@code Channel} wrapper say, may record the consumer before
 * {@code basicConsume} returns. The client copies the consumers it registers again right after
 * {@code handleTopologyRecoveryStarted}, so the recovery listener waits there until every {@code basicConsume} that
 * started before the recovery has returned, and the source has cancelled any consumer one of them returned after a
 * shutdown. It waits until {@link #TOPOLOGY_RECOVERY_WAIT_NANOS} after the client called
 * {@code handleRecoveryStarted}, at most. Every source on one connection counts from that call, so their waits overlap
 * instead of adding up.
 * <p>
 * The client recovers every consumer on the connection after that copy, those of other sources included. A
 * {@code basicConsume} the client never answers would hold them all up for as long as the channel's RPC timeout, and
 * with no end when that timeout is 0, so the wait ends with a {@code warn}. The client never answers a
 * {@code basicConsume} when it gives up waiting on a configured {@code shutdownExecutor}, or when code outside the
 * source makes a call on the channel and the broker closes the channel before answering it.
 * <p>
 * The client records a consumer only once its call on the closed channel underneath has returned, so when the wait
 * ends it has no record of a call still waiting there. On a channel that isn't the client's own
 * {@code AutorecoveringChannel}, a thread paused past the end of the wait, after the client recorded the consumer and
 * before the source cancelled it, lets the client register that consumer again, and the source then stops, see
 * {@link #registeredAgain()}. A {@code Recoverable} connection that passes this source's listener on through an adapter
 * without {@code handleTopologyRecoveryStarted} skips the wait, and the client may then register such a consumer again.
 * <p>
 * The client calls {@code handleRecovery} on its listeners one after another and stops at the first that throws. A
 * listener that throws from {@code handleTopologyRecoveryStarted} or {@code handleRecovery} stops the client before it
 * reports the end of the recovery to this source. The source then waits for a recovery that never ends, until the next
 * recovery ends. {@link #cancelRetired(Channel)} logs that at {@code warn} once the channel has been open for a minute.
 * <p>
 * Internal, not API.
 */
public final class RabbitMqConsumerRecovery {

    private final AtomicReference<@Nullable String> consumerTag;
    private final String queue;
    private final Logger log;
    private final LongSupplier nanoTime;
    private final Object lock = new Object();
    private boolean detached;
    private @Nullable Runnable removal;
    // Whether attachTo added the recovery listener, and channelShutDown cancels the held consumer. Written under lock.
    private volatile boolean cancelsAtShutdown;
    // From the start of a recovery of the connection to its end. Under lock.
    private boolean recovering;
    // How long after the start of the current recovery handleTopologyRecoveryStarted stops waiting. Under lock.
    private long topologyRecoveryWaitEndsNanos;
    // From the start of a consume(..) until it holds its tag, or has cancelled it after a shutdown. Under lock.
    private boolean consuming;
    // The number of the channel the consume(..) in flight runs on, for the warning in handleTopologyRecoveryStarted.
    // Under lock.
    private int consumingOnChannel;
    // Whether the consume(..) in flight runs on the channel underneath an AutorecoveringChannel, which records no
    // consumer. Under lock.
    private boolean consumingUnrecorded;
    // Whether channelShutDown ran while a consume(..) was in flight, so the consume cancels the tag it gets. Under lock.
    private boolean shutDownWhileConsuming;
    // Consumers the source no longer wants and has not yet seen cancelled. Under lock.
    private final Set<String> retired = new LinkedHashSet<>();
    // Consumers the client may still call back with a delivery, see consumer(..)
    private final Set<String> calledBack = ConcurrentHashMap.newKeySet();
    private volatile @Nullable String registeredAgain;
    // When cancelRetired first found the channel open during the current recovery, and whether it has warned about
    // that recovery. Under lock.
    private boolean openDuringRecovery;
    private long openDuringRecoverySinceNanos;
    private boolean warnedAboutRecovery;

    static final long UNFINISHED_RECOVERY_WARNING_NANOS = TimeUnit.MINUTES.toNanos(1);

    /**
     * How long after {@code handleRecoveryStarted} the recovery listener stops waiting in
     * {@code handleTopologyRecoveryStarted} for a {@code basicConsume} that started before the recovery, on a channel
     * that isn't the client's own {@code AutorecoveringChannel}. It is the client's default delay before it recovers a
     * connection, {@link ConnectionFactory#DEFAULT_NETWORK_RECOVERY_INTERVAL}.
     */
    static final long TOPOLOGY_RECOVERY_WAIT_NANOS = TimeUnit.MILLISECONDS.toNanos(ConnectionFactory.DEFAULT_NETWORK_RECOVERY_INTERVAL);

    /**
     * @param consumerTag The source's consumer tag. The source clears it on its own when it stops.
     * @param queue       The queue the source consumes from, only used in log messages.
     * @param log         The source's own logger.
     */
    public RabbitMqConsumerRecovery(AtomicReference<@Nullable String> consumerTag, String queue, Logger log) {
        this(consumerTag, queue, log, System::nanoTime);
    }

    RabbitMqConsumerRecovery(AtomicReference<@Nullable String> consumerTag, String queue, Logger log, LongSupplier nanoTime) {
        this.consumerTag = requireNonNull(consumerTag, "consumerTag cannot be null");
        this.queue = requireNonNull(queue, "queue cannot be null");
        this.log = requireNonNull(log, "log cannot be null");
        this.nanoTime = requireNonNull(nanoTime, "nanoTime cannot be null");
    }

    /**
     * Starts following the recoveries of {@code connection}, which has to be {@link Recoverable}, as the client's own
     * {@link AutorecoveringConnection} is. From then on {@link #channelShutDown(Channel)} cancels the source's
     * consumer. Does nothing after {@link #detach()}. It has to be the connection the source was built with. The one a
     * channel reports through {@link Channel#getConnection()} is the plain connection underneath, which never calls a
     * recovery listener.
     * <p>
     * On a connection that isn't {@code Recoverable} this adds no listener, and the source doesn't cancel its consumer
     * and lets the client recover it, as 0.34.0 did. When {@code channel} recovers, as a channel from a
     * {@code Connection} that wraps an {@code AutorecoveringConnection} without being {@code Recoverable} itself does,
     * this logs that at {@code warn}.
     *
     * @param channel The channel the source consumes on, created from {@code connection}.
     */
    public void attachTo(Connection connection, Channel channel) {
        requireNonNull(connection, "connection cannot be null");
        requireNonNull(channel, "channel cannot be null");
        if (!(connection instanceof Recoverable recoverable)) {
            if (channel instanceof Recoverable) {
                log.warn("The channel of the source on queue \"{}\" recovers, but its connection is a {}, which isn't "
                        + "Recoverable, so the source can't tell when a recovery ends. The source doesn't cancel its "
                        + "consumer and lets the client recover it, as 0.34.0 did, and the client may call it back from the "
                        + "closed channel and from the recovered one. Unless the channel is the client's own "
                        + "AutorecoveringChannel, the source can't tell those deliveries apart, and handles a message twice "
                        + "when the closed channel's delivery of it reaches the source after the shutdown. With topology "
                        + "recovery off, the client doesn't recover the consumer, and the source consumes nothing after a "
                        + "recovery. Build the source with the AutorecoveringConnection itself, or with a Connection that is "
                        + "Recoverable.", queue, connection.getClass().getName());
            }
            return;
        }
        synchronized (lock) {
            if (detached || removal != null) {
                return;
            }
            RecoveryListener created = new Registration();
            recoverable.addRecoveryListener(created);
            removal = () -> recoverable.removeRecoveryListener(created);
            cancelsAtShutdown = true;
        }
    }

    /**
     * Whether {@link #channelShutDown(Channel)} cancels the source's consumer, which it does once
     * {@link #attachTo(Connection, Channel)} has added its listener to a {@link Recoverable} connection. Otherwise the
     * client recovers that consumer, and the source keeps handing over its deliveries after a shutdown.
     */
    public boolean cancelsAtShutdown() {
        return cancelsAtShutdown;
    }

    /**
     * Stops following recoveries. Safe to call more than once, and before {@link #attachTo(Connection, Channel)}.
     */
    public void detach() {
        Runnable toRun;
        synchronized (lock) {
            detached = true;
            toRun = removal;
            removal = null;
        }
        if (toRun != null) {
            toRun.run();
        }
    }

    /**
     * Cancels every consumer the source holds or has retired on {@code channel}, and stops holding them. Call it from a
     * shutdown listener on {@code channel}, which the client calls before it starts a recovery. It doesn't wait for a
     * {@link #consume(Channel, Consume)} still in {@code basicConsume}, since the client may call it on the thread
     * that reads the connection's frames, and that call may need that thread for its reply. It marks the consume
     * instead, and the consume cancels the consumer it gets.
     * <p>
     * Until {@link #cancelsAtShutdown()}, this cancels only the retired consumers, and the source keeps holding its
     * consumer for the client to recover.
     * <p>
     * The client's own {@code AutorecoveringChannel}, and a channel that passes {@code basicCancel} on to one, removes
     * its record of a consumer before it tries to send the cancel. So no recovery registers a consumer cancelled here
     * again. Sending the cancel fails on the closed channel, and that failure is logged at {@code debug}.
     */
    public void channelShutDown(Channel channel) {
        requireNonNull(channel, "channel cannot be null");
        List<String> toCancel = new ArrayList<>();
        synchronized (lock) {
            String held = cancelsAtShutdown ? consumerTag.getAndSet(null) : null;
            if (held != null) {
                toCancel.add(held);
            }
            if (cancelsAtShutdown && consuming) {
                shutDownWhileConsuming = true;
            }
            toCancel.addAll(retired);
            retired.clear();
        }
        for (String tag : toCancel) {
            cancelOnClosedChannel(channel, tag);
        }
    }

    // Exception rather than IOException, since a TrafficListener written in Kotlin can throw a checked exception javac
    // does not know of, and the cancels after a failed one still have to run
    private void cancelOnClosedChannel(Channel channel, String tag) {
        try {
            channel.basicCancel(tag);
        } catch (Exception e) {
            log.debug("Cancelled consumer \"{}\" on queue \"{}\" after its channel shut down, and the channel refused to "
                    + "send the cancel.", tag, queue, e);
        }
    }

    /**
     * The consumer a source registers, which hands each delivery to {@code onDelivery} and a cancel the broker sends to
     * {@code onCancel}, and also keeps track of whether the client may still call it back with a delivery, see
     * {@link #isCallingBack()}.
     * <p>
     * The client calls one channel's consumers back one at a time, in the order the frames arrived. A {@code CancelOk}
     * follows every delivery sent to that consumer before it, so once the client has called {@code handleCancelOk},
     * {@code handleCancel} or {@code handleShutdownSignal}, the consumer has handed over every delivery it got.
     * {@code basicCancel} returns before that, as soon as the reply arrives.
     * <p>
     * Once {@link #cancelsAtShutdown()}, a second {@code handleConsumeOk} means the consumer was registered again after
     * {@link #channelShutDown(Channel)} cancelled it, and {@link #registeredAgain()} reports it. Before that, a second
     * {@code handleConsumeOk} is the client recovering the consumer, and the consumer goes on handing over deliveries.
     */
    public Consumer consumer(DeliverCallback onDelivery, CancelCallback onCancel) {
        requireNonNull(onDelivery, "onDelivery cannot be null");
        requireNonNull(onCancel, "onCancel cannot be null");
        AtomicBoolean registered = new AtomicBoolean();
        return new Consumer() {
            @Override
            public void handleConsumeOk(String consumerTag) {
                if (!registered.compareAndSet(false, true) && cancelsAtShutdown) {
                    registeredAgain = consumerTag;
                    return;
                }
                calledBack.add(consumerTag);
            }

            @Override
            public void handleCancelOk(String consumerTag) {
                calledBack.remove(consumerTag);
            }

            @Override
            public void handleCancel(String consumerTag) throws IOException {
                calledBack.remove(consumerTag);
                onCancel.handle(consumerTag);
            }

            @Override
            public void handleShutdownSignal(String consumerTag, ShutdownSignalException sig) {
                calledBack.remove(consumerTag);
            }

            @Override
            public void handleRecoverOk(String consumerTag) {
            }

            @Override
            public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
                onDelivery.handle(consumerTag, new Delivery(envelope, properties, body));
            }
        };
    }

    /**
     * The tag of a consumer from {@link #consumer(DeliverCallback, CancelCallback)} that was registered a second time,
     * or {@code null}. A {@code Channel} that wraps the client's own {@code AutorecoveringChannel} and doesn't pass
     * {@code basicCancel} on does that in a recovery. The client may then call that consumer back from the closed
     * channel and the recovered one, and the source can't tell their deliveries apart.
     */
    public @Nullable String registeredAgain() {
        return registeredAgain;
    }

    /**
     * Whether the client may still call back a consumer from {@link #consumer(DeliverCallback, CancelCallback)} with a
     * delivery. A source that cancelled its consumer starts a new one only once this is {@code false}, since a delivery
     * the client has not handed over yet would otherwise wait in memory while the new consumer gets a full
     * {@code prefetchCount} of its own.
     */
    public boolean isCallingBack() {
        return !calledBack.isEmpty();
    }

    /**
     * Registers the source's consumer by passing {@code basicConsume} the channel to call {@code basicConsume} on, and
     * holds the tag it returns. Does nothing while a recovery of the connection runs. The lock is not held while
     * {@code basicConsume} runs.
     * <p>
     * Once {@link #cancelsAtShutdown()}, the channel passed to {@code basicConsume} is the one underneath the client's
     * own {@code AutorecoveringChannel}, from {@code getDelegate()}. The client never records that consumer, and no
     * recovery registers it again. Acknowledgements and cancels sent on the {@code AutorecoveringChannel} go to the
     * same channel underneath. Any other channel is passed as it is.
     * <p>
     * A {@link #channelShutDown(Channel)} during the call finds no tag to cancel. When one ran, this cancels the
     * consumer {@code basicConsume} returns. On a channel that isn't the client's own {@code AutorecoveringChannel},
     * that cancel deletes the client's record of the consumer, and the recovery listener waits in
     * {@code handleTopologyRecoveryStarted} until this has returned, for at most {@link #TOPOLOGY_RECOVERY_WAIT_NANOS}
     * after the recovery started. A thread paused past the end of that wait, after the client recorded the consumer and
     * before this cancelled it, lets the client register the consumer again, and the source then stops, see
     * {@link #registeredAgain()}.
     */
    public void consume(Channel channel, Consume basicConsume) throws IOException {
        requireNonNull(channel, "channel cannot be null");
        requireNonNull(basicConsume, "basicConsume cannot be null");
        int channelNumber = channel.getChannelNumber();
        Channel consumeOn;
        synchronized (lock) {
            if (recovering || consuming) {
                return;
            }
            consumeOn = cancelsAtShutdown && channel instanceof AutorecoveringChannel recoveringChannel
                    ? recoveringChannel.getDelegate() : channel;
            consuming = true;
            consumingOnChannel = channelNumber;
            consumingUnrecorded = consumeOn != channel;
            shutDownWhileConsuming = false;
        }
        try {
            String tag = basicConsume.consume(consumeOn);
            boolean cancel;
            synchronized (lock) {
                cancel = shutDownWhileConsuming;
                if (!cancel) {
                    consumerTag.set(tag);
                }
            }
            if (cancel) {
                cancelOnClosedChannel(consumeOn, tag);
            }
        } finally {
            synchronized (lock) {
                consuming = false;
                shutDownWhileConsuming = false;
                lock.notifyAll();
            }
        }
    }

    /**
     * Stops holding {@code tag}, if the source holds it, and keeps it for {@link #cancelRetired(Channel)} to cancel.
     */
    public void retire(String tag) {
        requireNonNull(tag, "tag cannot be null");
        synchronized (lock) {
            String held = consumerTag.get();
            // By value, since a tag the client decodes from a frame can equal the held one without being the same String
            if (tag.equals(held)) {
                consumerTag.compareAndSet(held, null);
            }
            retired.add(tag);
        }
    }

    /**
     * Cancels every retired consumer on {@code channel}. Does nothing while a recovery runs.
     * <p>
     * A consumer is forgotten once its cancel returns, or fails with a {@link ShutdownSignalException}, with an
     * {@link IOException} caused by one, or with the {@code IOException} the client throws for a tag it has no consumer
     * for. In each of those the client no longer has the consumer, or the channel it was on is closing. Any other
     * failure, an {@code IOException} from a {@code TrafficListener} written in Kotlin or a
     * {@link ChannelContinuationTimeoutException} say, may leave the consumer registered, and the next call cancels it
     * again.
     *
     * @return {@code true} when no retired consumer is left.
     * @throws IOException The failure of a cancel after which the consumer may still be registered.
     */
    public boolean cancelRetired(Channel channel) throws IOException {
        requireNonNull(channel, "channel cannot be null");
        List<String> toCancel;
        synchronized (lock) {
            toCancel = recovering ? null : new ArrayList<>(retired);
        }
        if (toCancel == null) {
            warnIfRecoveryLooksUnfinished(channel);
            return false;
        }
        for (String tag : toCancel) {
            Throwable failure = null;
            try {
                channel.basicCancel(tag);
            } catch (Throwable e) {
                failure = e;
            }
            if (failure != null && !isGone(failure)) {
                throw asIoException(failure);
            }
            synchronized (lock) {
                retired.remove(tag);
            }
            if (failure != null) {
                log.debug("Cancelling consumer \"{}\" on queue \"{}\" failed, and the client no longer has it.", tag, queue, failure);
            }
        }
        synchronized (lock) {
            return retired.isEmpty();
        }
    }

    // ChannelN.basicCancel throws a plain IOException with this message, and writes nothing, for a tag it has no
    // consumer for
    private static final String UNKNOWN_CONSUMER_TAG = "Unknown consumerTag";

    // A shutdown means the channel is closing, and the consumer with it. ChannelN.basicCancel wraps one that ends the
    // wait for the reply in an IOException. Any other IOException, from a TrafficListener written in Kotlin or NIO's
    // "Frame enqueuing failed", say, may come before the cancel is written.
    private static boolean isGone(Throwable failure) {
        if (failure instanceof ShutdownSignalException) {
            return true;
        }
        return failure instanceof IOException
                && (UNKNOWN_CONSUMER_TAG.equals(failure.getMessage()) || failure.getCause() instanceof ShutdownSignalException);
    }

    private void warnIfRecoveryLooksUnfinished(Channel channel) {
        boolean channelOpen = channel.isOpen();
        long now = nanoTime.getAsLong();
        boolean warn;
        synchronized (lock) {
            warn = recovering && recoveryLooksUnfinished(channelOpen, now);
        }
        if (warn) {
            log.warn("A connection recovery under queue \"{}\" started, and the channel has been open again for a minute "
                    + "without the client reporting that the recovery ended. A RecoveryListener that throws from "
                    + "handleTopologyRecoveryStarted or handleRecovery keeps the client from reporting it. Until the next "
                    + "recovery ends, this source neither registers a consumer nor cancels one.", queue);
        }
    }

    // Under lock. True once per recovery, when the channel has stayed open for UNFINISHED_RECOVERY_WARNING_NANOS.
    private boolean recoveryLooksUnfinished(boolean channelOpen, long now) {
        if (!channelOpen) {
            openDuringRecovery = false;
            return false;
        }
        if (!openDuringRecovery) {
            openDuringRecovery = true;
            openDuringRecoverySinceNanos = now;
            return false;
        }
        if (warnedAboutRecovery || now - openDuringRecoverySinceNanos < UNFINISHED_RECOVERY_WARNING_NANOS) {
            return false;
        }
        warnedAboutRecovery = true;
        return true;
    }

    // Under lock
    private void startWatchingRecovery() {
        openDuringRecovery = false;
        warnedAboutRecovery = false;
    }

    private static IOException asIoException(Throwable failure) {
        if (failure instanceof IOException ioException) {
            return ioException;
        }
        if (failure instanceof RuntimeException runtimeException) {
            throw runtimeException;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        // A checked exception javac does not know of, which a TrafficListener written in Kotlin can throw
        return new IOException(failure);
    }

    /**
     * The {@code basicConsume} call {@link #consume(Channel, Consume)} makes.
     */
    @FunctionalInterface
    public interface Consume {
        String consume(Channel channel) throws IOException;
    }

    private final class Registration implements RecoveryListener {

        @Override
        public void handleRecoveryStarted(Recoverable recoverable) {
            synchronized (lock) {
                recovering = true;
                topologyRecoveryWaitEndsNanos = System.nanoTime() + TOPOLOGY_RECOVERY_WAIT_NANOS;
                startWatchingRecovery();
            }
        }

        // The client takes its copy of the consumers to register again right after this returns. A consume on a
        // channel that isn't the client's own AutorecoveringChannel may still be in basicConsume on the closed channel,
        // and the client may record its consumer before that returns, so this waits until the consume has held or
        // cancelled that consumer. It runs on the thread of the connection that shut down, which reads no frames any
        // more. Every consumer on the connection waits for this, so the wait ends TOPOLOGY_RECOVERY_WAIT_NANOS after
        // the recovery started, the same moment for every source on the connection.
        @Override
        public void handleTopologyRecoveryStarted(Recoverable recoverable) {
            int channelNumber;
            synchronized (lock) {
                while (consuming && !consumingUnrecorded) {
                    long remaining = topologyRecoveryWaitEndsNanos - System.nanoTime();
                    if (remaining <= 0) {
                        break;
                    }
                    try {
                        TimeUnit.NANOSECONDS.timedWait(lock, remaining);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (!consuming || consumingUnrecorded) {
                    return;
                }
                channelNumber = consumingOnChannel;
            }
            log.warn("The source on queue \"{}\" started a basicConsume on channel {} before the connection shut down, and "
                    + "it still hasn't returned {} ms after the client started recovering the connection. The client "
                    + "now recovers the consumers of the connection without waiting for it. If the client recorded "
                    + "that consumer before this warning, it registers it a second time, and the source stops.", queue,
                    channelNumber,
                    TimeUnit.NANOSECONDS.toMillis(TOPOLOGY_RECOVERY_WAIT_NANOS));
        }

        @Override
        public void handleRecovery(Recoverable recoverable) {
            synchronized (lock) {
                recovering = false;
                startWatchingRecovery();
            }
        }
    }
}

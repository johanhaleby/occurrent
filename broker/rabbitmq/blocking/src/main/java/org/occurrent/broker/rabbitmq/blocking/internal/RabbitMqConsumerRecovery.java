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
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownSignalException;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import static java.util.Objects.requireNonNull;

/**
 * Registers and cancels the consumer of {@code RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource}.
 * <p>
 * The source registers its consumer on the channel it was built with, and the client keeps a record of it, as in
 * 0.34.0. With topology recovery on, a connection recovery registers that consumer again, and the source keeps it. The
 * client keeps its record of an auto-delete queue while that consumer is on the queue.
 * <p>
 * On a {@link Recoverable} connection the client calls {@link RecoveryListener#handleRecoveryStarted(Recoverable)},
 * then recovers its channels, then its topology, and only then calls
 * {@link RecoveryListener#handleRecovery(Recoverable)}. Topology recovery registers every consumer the client has a
 * record of, so {@link #consume(Channel, Consume)} and {@link #cancelRetired(Channel)} do nothing from the start of a
 * recovery to its end. A recovery that ran no topology recovery registered nothing, so the source retires its consumer,
 * cancels it once the recovery has ended, and registers a new one. On a connection that isn't {@code Recoverable} the
 * source can't tell when a recovery ends, see {@link #attachTo(Connection, Channel)}.
 * <p>
 * No thread that reads the frames of a live connection waits for a call this class makes to the client. The lock is
 * held only while this class updates its own fields, never across a call to the channel.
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
    // From the start of a recovery of the connection to its end. Under lock.
    private boolean recovering;
    // Whether the client called handleTopologyRecoveryStarted during the current recovery. Under lock.
    private boolean topologyRecovered;
    // From the start of a consume(..) until it holds its tag. Under lock.
    private boolean consuming;
    // The number of the channel the consume(..) in flight runs on, for the warning in handleRecovery. Under lock.
    private int consumingOnChannel;
    // Consumers the source no longer wants and has not yet seen cancelled. Under lock.
    private final Set<String> retired = new LinkedHashSet<>();
    // Consumers the client may still call back with a delivery, see consumer(..)
    private final Set<String> calledBack = ConcurrentHashMap.newKeySet();
    // When cancelRetired first found the channel open during the current recovery, and whether it has warned about
    // that recovery. Under lock.
    private boolean openDuringRecovery;
    private long openDuringRecoverySinceNanos;
    private boolean warnedAboutRecovery;

    static final long UNFINISHED_RECOVERY_WARNING_NANOS = TimeUnit.MINUTES.toNanos(1);

    /**
     * @param consumerTag The source's consumer tag. The source clears it on its own when it stops.
     * @param queue       The queue the source consumes from, for the log.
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
     * {@link AutorecoveringConnection} is. Does nothing after {@link #detach()}. It has to be the connection the source
     * was built with. The one a channel reports through {@link Channel#getConnection()} is the plain connection
     * underneath, which never calls a recovery listener.
     * <p>
     * On a connection that isn't {@code Recoverable} this adds no listener, and the source lets the client recover its
     * consumer, as 0.34.0 did. When {@code channel} recovers, as a channel from a {@code Connection} that wraps an
     * {@code AutorecoveringConnection} without being {@code Recoverable} itself does, this logs that at {@code warn}.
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
        }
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
     * The consumer a source registers, which hands each delivery to {@code onDelivery} and a cancel the broker sends to
     * {@code onCancel}, and also keeps track of whether the client may still call it back with a delivery, see
     * {@link #isCallingBack()}.
     * <p>
     * The client calls one channel's consumers back one at a time, in the order the frames arrived. A {@code CancelOk}
     * follows every delivery sent to that consumer before it, so once the client has called {@code handleCancelOk},
     * {@code handleCancel} or {@code handleShutdownSignal}, the consumer has handed over every delivery it got.
     * {@code basicCancel} returns before that, as soon as the reply arrives.
     * <p>
     * A second {@code handleConsumeOk} is the client registering the consumer again in a recovery, and the consumer
     * goes on handing over deliveries.
     */
    public Consumer consumer(DeliverCallback onDelivery, CancelCallback onCancel) {
        requireNonNull(onDelivery, "onDelivery cannot be null");
        requireNonNull(onCancel, "onCancel cannot be null");
        return new Consumer() {
            @Override
            public void handleConsumeOk(String consumerTag) {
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
     * Whether the client may still call back a consumer from {@link #consumer(DeliverCallback, CancelCallback)} with a
     * delivery. A source that cancelled its consumer starts a new one only once this is {@code false}, since a delivery
     * the client has not handed over yet would otherwise wait in memory while the new consumer gets a full
     * {@code prefetchCount} of its own.
     */
    public boolean isCallingBack() {
        return !calledBack.isEmpty();
    }

    /**
     * Registers the source's consumer by passing {@code basicConsume} the channel, and holds the tag it returns. Does
     * nothing while a recovery of the connection runs. The lock is not held while {@code basicConsume} runs.
     * <p>
     * It holds the tag also when the channel shut down during the call, as 0.34.0 did, and lets the client recover that
     * consumer.
     */
    public void consume(Channel channel, Consume basicConsume) throws IOException {
        requireNonNull(channel, "channel cannot be null");
        requireNonNull(basicConsume, "basicConsume cannot be null");
        int channelNumber = channel.getChannelNumber();
        synchronized (lock) {
            if (recovering || consuming) {
                return;
            }
            consuming = true;
            consumingOnChannel = channelNumber;
        }
        try {
            String tag = basicConsume.consume(channel);
            consumerTag.set(tag);
        } finally {
            synchronized (lock) {
                consuming = false;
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
                topologyRecovered = false;
                startWatchingRecovery();
            }
        }

        @Override
        public void handleTopologyRecoveryStarted(Recoverable recoverable) {
            synchronized (lock) {
                topologyRecovered = true;
            }
        }

        // The client runs topology recovery, and registers again the consumers it has a record of, exactly when it
        // calls handleTopologyRecoveryStarted. Without that call it registered none, and a held consumer hears nothing.
        @Override
        public void handleRecovery(Recoverable recoverable) {
            int consumingOn;
            synchronized (lock) {
                recovering = false;
                startWatchingRecovery();
                if (!topologyRecovered) {
                    String held = consumerTag.getAndSet(null);
                    if (held != null) {
                        retired.add(held);
                    }
                }
                consumingOn = consuming ? consumingOnChannel : -1;
            }
            if (consumingOn >= 0) {
                log.warn("The source on queue \"{}\" started a basicConsume on channel {} before the connection shut down, "
                        + "and it still hasn't returned now that the client has recovered the connection. The source "
                        + "registers no consumer until that basicConsume returns, which takes as long as the channel's RPC "
                        + "timeout, and has no end when that timeout is 0.", queue, consumingOn);
            }
        }
    }
}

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

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.ConsumerRecoveryListener;
import com.rabbitmq.client.impl.recovery.RecordedConsumer;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSource;
import org.slf4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import static java.util.Objects.requireNonNull;

/**
 * Registers and cancels the consumer of {@link RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource}, and
 * keeps the source's consumer tag true across an automatic connection recovery. Public only because the two sources
 * live in different packages. Not part of the supported API.
 * <p>
 * A recovered connection registers the source's consumer on the recovered channel again only when topology recovery
 * is turned on. The client then reports the tag the consumer ended up with. With topology recovery turned off nothing
 * registers it, and the tag the source holds names a consumer that no longer exists. The source's poll starts a
 * consumer only while it holds no tag, so it would never consume again. This clears the tag in that case, and on its
 * next tick the poll cancels the old consumer, which the client still keeps a record of, and registers a new one.
 * <p>
 * The client calls a connection's {@link RecoveryListener#handleRecoveryStarted(Recoverable)}, then recovers its
 * channels, then its topology, and only then calls {@link RecoveryListener#handleRecovery(Recoverable)}. The tag is
 * therefore judged on the last of those. A channel's own recovery listener runs before the topology is recovered and
 * could not tell the two cases apart.
 * <p>
 * Topology recovery registers every consumer the client has a record of when the recovery reaches its consumers, after
 * the channels have recovered, including one the source cancels while the recovery runs. So {@link #consume(Consume)}
 * and {@link #cancelRetired(Channel)} do nothing from the start of a recovery to its end, and a consumer the source no
 * longer wants stays retired until a cancel that no recovery overlapped has removed it.
 * <p>
 * The client calls {@code handleRecovery} on its listeners one after another and stops at the first that throws. A
 * listener that throws from {@code handleTopologyRecoveryStarted} or {@code handleRecovery} stops the client before it
 * reports the end of the recovery to this source. The source then waits for a recovery that never ends, until the next
 * recovery ends. {@link #cancelRetired(Channel)} logs that at {@code warn} once the channel has been open for a minute.
 */
public final class RabbitMqConsumerRecovery {

    private final AtomicReference<@Nullable String> consumerTag;
    private final String queue;
    private final Logger log;
    private final LongSupplier nanoTime;
    private final Object lock = new Object();
    private volatile boolean detached;
    // Kept through detach so channel teardown can forget a retired registration too.
    private @Nullable Registration registration;
    // Set while consume calls basicConsume, which runs with no lock held, and the cancels brokerCancelled received
    // meanwhile. Under lock.
    private boolean consuming;
    private final Set<String> cancelledWhileConsuming = new LinkedHashSet<>();
    private @Nullable Runnable removal;
    // Raised when a recovery starts and again when it ends, so it is odd while one runs, and a change across a call to
    // the channel means a recovery overlapped that call. Under lock.
    private long recoveryCount;
    // Consumers the source no longer wants and has not yet seen cancelled. Under lock.
    private final Set<String> retired = new LinkedHashSet<>();
    // Every basicCancel cancelRetired has sent, failed ones included. Under lock.
    private long cancelsSent;
    // When cancelRetired first found the channel open during the current recovery, and whether it has warned about
    // that recovery. Under lock.
    private boolean openDuringRecovery;
    private long openDuringRecoverySinceNanos;
    private boolean warnedAboutRecovery;

    static final long UNFINISHED_RECOVERY_WARNING_NANOS = TimeUnit.MINUTES.toNanos(1);

    /**
     * @param consumerTag The source's consumer tag. The source clears it on its own when it stops, so the recovery
     *                    callbacks write it only by compare-and-set, after comparing the tag by value.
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
     * Checks the supplied connection and channel for {@link Recoverable} before the source sets up the channel.
     * <p>
     * If wrappers expose only {@link Connection} and {@link Channel}, this check accepts them even if the client
     * underneath recovers. With topology recovery off, the source starts and then consumes nothing after the client
     * reopens the channel without its consumer. Pass the client's own {@link AutorecoveringConnection} to the source
     * builder or keep topology recovery on so the client restores the consumer.
     *
     * @throws IllegalArgumentException if the connection or channel implements {@code Recoverable} and the connection
     *                                  is not the Java client's own {@code AutorecoveringConnection}
     */
    public static void requireSupportedConnection(Connection connection, Channel channel, String queue) {
        if (!(connection instanceof AutorecoveringConnection)
                && (connection instanceof Recoverable || channel instanceof Recoverable)) {
            throw new IllegalArgumentException("The RabbitMQ source on queue \"" + queue
                    + "\" needs the Java client's own AutorecoveringConnection to follow automatic recovery. "
                    + "With topology recovery on, the client can register a consumer tag twice and RabbitMQ can close "
                    + "the shared connection with 530. With topology recovery off, the source stops consuming after "
                    + "a recovery.");
        }
    }

    /**
     * Starts following the recoveries of the Java client's own {@link AutorecoveringConnection}. The connection must
     * be the one passed to the source builder. On the client's recovering channel, {@link Channel#getConnection()}
     * returns the plain connection underneath.
     * <p>
     * Wrappers that expose only {@link Connection} and {@link Channel} pass the startup check. This method adds no
     * recovery listeners for them.
     * <p>
     * With those wrappers and topology recovery off, the source starts and then consumes nothing after the client
     * reopens the channel without its consumer. Pass the client's own {@code AutorecoveringConnection} to the builder
     * or keep topology recovery on so the client restores the consumer.
     * <p>
     * A detached source adds no listeners.
     *
     * @param channel The channel the source consumes on, created from {@code connection}.
     * @throws IllegalArgumentException if the connection or channel implements {@code Recoverable} and the connection
     *                                  is not the Java client's own {@code AutorecoveringConnection}
     */
    public void attachTo(Connection connection, Channel channel) {
        requireNonNull(connection, "connection cannot be null");
        requireNonNull(channel, "channel cannot be null");
        requireSupportedConnection(connection, channel, queue);
        if (!(connection instanceof AutorecoveringConnection recovering)) {
            return;
        }
        synchronized (lock) {
            if (detached || removal != null) {
                return;
            }
            Registration created = new Registration(recovering, channel);
            recovering.addRecoveryListener(created);
            try {
                recovering.addConsumerRecoveryListener(created);
            } catch (Throwable e) {
                // No removal is set, so detach() would leave the first listener on the connection
                new RabbitMqTeardown(e).run(() -> recovering.removeRecoveryListener(created));
                throw e;
            }
            registration = created;
            // Both removals run, also when the first throws.
            removal = () -> new RabbitMqTeardown(null)
                    .run(() -> recovering.removeRecoveryListener(created))
                    .run(() -> recovering.removeConsumerRecoveryListener(created))
                    .finish();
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
     * Registers on the current channel. On the client's own recovering channel, keeps the delegate that accepted the
     * tag with its topology record.
     */
    public String register(Channel channel, Consumer callback) throws IOException {
        Registration current;
        synchronized (lock) {
            current = registration;
        }
        if (!(channel instanceof AutorecoveringChannel recovering) || current == null || current.channel != channel) {
            return channel.basicConsume(queue, false, callback);
        }

        // The wrapper would record the tag without knowing which delegate accepted it.
        Channel delegate = recovering.getDelegate();
        String tag = delegate.basicConsume(queue, false, callback);
        synchronized (lock) {
            if (!detached) {
                current.connection.getRecordedConsumers().put(tag, new SourceConsumer(recovering, delegate, tag, callback));
            }
        }
        return tag;
    }

    /**
     * Removes the source's consumer records before the channel close can wait for the broker.
     */
    public void forgetConsumer(Channel channel) {
        String tag = consumerTag.getAndSet(null);
        if (channel instanceof AutorecoveringChannel recovering) {
            Registration current;
            synchronized (lock) {
                current = registration;
            }
            if (current != null && current.channel == channel) {
                // Registration on a delegate does not add the tag to the wrapper's close list.
                current.recordedOnChannel().forEach(recovering::deleteRecordedConsumer);
            } else if (tag != null) {
                recovering.deleteRecordedConsumer(tag);
            }
        }
    }

    /**
     * Registers the source's consumer and holds its tag. Does nothing during recovery, after detach or while another
     * registration is pending.
     * <p>
     * The channel call runs outside the recovery lock. If recovery starts or ends during registration, the next poll
     * cancels the returned tag and any other consumer that recovery registered for this source.
     */
    public void consume(Consume basicConsume) throws IOException {
        requireNonNull(basicConsume, "basicConsume cannot be null");
        long startedUnder;
        synchronized (lock) {
            if (detached || consuming || isRecovering() || consumerTag.get() != null || !retired.isEmpty()) {
                return;
            }
            cancelledWhileConsuming.clear();
            consuming = true;
            startedUnder = recoveryCount;
        }
        String tag;
        try {
            tag = basicConsume.consume();
        } catch (Throwable e) {
            synchronized (lock) {
                consuming = false;
            }
            throw e;
        }
        synchronized (lock) {
            consuming = false;
            if (detached) {
                return;
            }
            if (recoveryCount != startedUnder) {
                retired.add(tag);
                retireUnknownRecordedConsumers();
            } else if (cancelledWhileConsuming.contains(tag)) {
                // A cancel delivered before basicConsume returned
                retired.add(tag);
            } else {
                consumerTag.set(tag);
            }
        }
    }

    // Under lock. The client records a consumer when basicConsume returns, and a recovery that ran meanwhile may have
    // registered it again under a tag the source never saw.
    private void retireUnknownRecordedConsumers() {
        Registration current = registration;
        if (current != null) {
            for (String recorded : current.recordedOnChannel()) {
                if (!recorded.equals(consumerTag.get())) {
                    retired.add(recorded);
                }
            }
        }
    }

    /**
     * Records a broker cancellation. One received while the registration call runs is kept until the call returns.
     */
    public void brokerCancelled(String tag) {
        requireNonNull(tag, "tag cannot be null");
        synchronized (lock) {
            if (replaceHeldTag(tag, null)) {
                retired.add(tag);
            }
            if (consuming) {
                cancelledWhileConsuming.add(tag);
            }
        }
    }

    /**
     * Stops holding {@code tag}, if the source holds it, and keeps it for {@link #cancelRetired(Channel)} to cancel.
     */
    public void retire(String tag) {
        requireNonNull(tag, "tag cannot be null");
        synchronized (lock) {
            replaceHeldTag(tag, null);
            retired.add(tag);
        }
    }

    /**
     * Cancels every retired consumer on {@code channel}. Does nothing while a recovery runs.
     * <p>
     * A consumer is forgotten once a cancel that no recovery overlapped returns, or fails with a
     * {@link ShutdownSignalException}, with an {@link IOException} caused by one, or with the {@code IOException} the
     * client throws for a tag it has no consumer for. In each of those the client no longer has the consumer, or the
     * channel it was on is closing. Any other failure, an {@code IOException} from a {@code TrafficListener} written in
     * Kotlin or a {@link ChannelContinuationTimeoutException} say, may leave the consumer registered, and the next call
     * cancels it again.
     *
     * @return {@code true} when no retired consumer is left.
     * @throws IOException The failure of a cancel after which the consumer may still be registered.
     */
    public boolean cancelRetired(Channel channel) throws IOException {
        return cancelRetired(channel, tag -> {
        }, tag -> {
        });
    }

    /**
     * {@link #cancelRetired(Channel)}, calling {@code cancelReturned} for every cancel that returned, and
     * {@code unknownToClient} for every retired consumer the client has no consumer for, both with no lock held.
     */
    public boolean cancelRetired(Channel channel, java.util.function.Consumer<String> cancelReturned,
                                 java.util.function.Consumer<String> unknownToClient) throws IOException {
        requireNonNull(channel, "channel cannot be null");
        requireNonNull(cancelReturned, "cancelReturned cannot be null");
        requireNonNull(unknownToClient, "unknownToClient cannot be null");
        List<String> toCancel;
        long before;
        synchronized (lock) {
            if (isRecovering()) {
                toCancel = null;
                before = 0;
            } else {
                before = recoveryCount;
                toCancel = new ArrayList<>(retired);
            }
        }
        if (toCancel == null) {
            warnIfRecoveryLooksUnfinished(channel);
            return false;
        }
        for (String tag : toCancel) {
            synchronized (lock) {
                if (registration != null && registration.recordedOnAnotherChannel(tag)) {
                    retired.remove(tag);
                    continue;
                }
                cancelsSent++;
            }
            Throwable failure = null;
            try {
                channel.basicCancel(tag);
            } catch (Throwable e) {
                failure = e;
            }
            // Also when a recovery overlapped it, since the client queued a handleCancelOk on whichever channel it reached
            if (failure == null) {
                cancelReturned.accept(tag);
            }
            boolean gone = failure == null || isGone(failure);
            boolean forgotten;
            synchronized (lock) {
                forgotten = gone && recoveryCount == before;
                if (forgotten) {
                    retired.remove(tag);
                }
            }
            if (!forgotten) {
                if (failure == null) {
                    return false;
                }
                throw asIoException(failure);
            }
            if (failure != null) {
                log.debug("Cancelling consumer \"{}\" on queue \"{}\" failed, and the client no longer has it.", tag, queue, failure);
                if (isUnknownToClient(failure)) {
                    unknownToClient.accept(tag);
                }
            }
        }
        synchronized (lock) {
            return retired.isEmpty();
        }
    }

    /**
     * How many cancels {@link #cancelRetired(Channel)} has sent so far, failed ones included. A source compares the
     * count before and after a call to tell whether that call cancelled a consumer, since a delivery the cancelled
     * consumer was sent can still be on its way to the source after the cancel returns.
     */
    public long cancelsSent() {
        synchronized (lock) {
            return cancelsSent;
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
        return isUnknownToClient(failure) || failure instanceof IOException && failure.getCause() instanceof ShutdownSignalException;
    }

    private static boolean isUnknownToClient(Throwable failure) {
        return failure instanceof IOException && UNKNOWN_CONSUMER_TAG.equals(failure.getMessage());
    }

    /**
     * Retires every consumer in {@code live} that the source neither holds nor has retired, so the next
     * {@link #cancelRetired(Channel)} cancels it. One whose {@code basicConsume} failed after the client had registered
     * it is such a consumer. Does nothing while a recovery runs or a registration is in flight, since it can report a
     * consumer before the source holds its tag.
     */
    public void retireUntracked(Set<String> live) {
        requireNonNull(live, "live cannot be null");
        synchronized (lock) {
            if (consuming || isRecovering()) {
                return;
            }
            String held = consumerTag.get();
            for (String tag : live) {
                if (!tag.equals(held)) {
                    retired.add(tag);
                }
            }
        }
    }

    // Under lock. By value, since a tag the client decodes from a frame can equal the held one without being the same
    // String
    private boolean replaceHeldTag(String expected, @Nullable String replacement) {
        String held = consumerTag.get();
        return expected.equals(held) && consumerTag.compareAndSet(held, replacement);
    }

    // Under lock
    private boolean isRecovering() {
        return recoveryCount % 2 != 0;
    }

    private void warnIfRecoveryLooksUnfinished(Channel channel) {
        boolean channelOpen = channel.isOpen();
        long now = nanoTime.getAsLong();
        boolean warn;
        synchronized (lock) {
            warn = isRecovering() && recoveryLooksUnfinished(channelOpen, now);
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
     * The {@code basicConsume} call {@link #consume(Consume)} makes.
     */
    @FunctionalInterface
    public interface Consume {
        String consume() throws IOException;
    }

    private final class SourceConsumer extends RecordedConsumer {
        private final Consumer callback;
        private Channel attemptedOn;
        private boolean registered;

        private SourceConsumer(AutorecoveringChannel channel, Channel delegate, String tag, Consumer callback) {
            super(channel, queue);
            consumerTag(tag).consumer(callback);
            this.callback = callback;
            this.attemptedOn = delegate;
            this.registered = true;
        }

        @Override
        public String recover() throws IOException {
            Channel delegate;
            String tag;
            synchronized (this) {
                tag = getConsumerTag();
                delegate = getDelegateChannel();
                if (detached || (delegate == attemptedOn && registered)) {
                    return tag;
                }
                if (delegate == attemptedOn) {
                    // A replay without a confirmed reply may already have registered this tag.
                    throw new IOException("Registration of consumer \"" + tag + "\" was already attempted on this channel");
                }
                attemptedOn = delegate;
                registered = false;
            }
            String recoveredTag = delegate.basicConsume(getQueue(), false, tag, false, false, null, callback);
            synchronized (this) {
                if (attemptedOn == delegate) {
                    consumerTag(recoveredTag);
                    registered = true;
                }
            }
            return recoveredTag;
        }
    }

    private final class Registration implements RecoveryListener, ConsumerRecoveryListener {
        private final AutorecoveringConnection connection;
        private final Channel channel;

        private Registration(AutorecoveringConnection connection, Channel channel) {
            this.connection = connection;
            this.channel = channel;
        }

        private Set<String> recordedOnChannel() {
            var recorded = connection.getRecordedConsumers();
            Set<String> tags = new LinkedHashSet<>();
            synchronized (recorded) {
                recorded.forEach((tag, consumer) -> {
                    if (consumer.getChannel() == channel) {
                        tags.add(tag);
                    }
                });
            }
            return tags;
        }

        private boolean recordedOnAnotherChannel(String tag) {
            RecordedConsumer recorded = connection.getRecordedConsumers().get(tag);
            return recorded != null && recorded.getChannel() != channel;
        }

        // The tag the source held when the recovery started, and whether the client re-registered it since. Under lock.
        private @Nullable String tagAtStart;
        private boolean reRegistered;

        @Override
        public void handleRecoveryStarted(Recoverable recoverable) {
            synchronized (lock) {
                if (!isRecovering()) {
                    recoveryCount++;
                }
                startWatchingRecovery();
                reRegistered = false;
                tagAtStart = consumerTag.get();
            }
        }

        @Override
        public void consumerRecovered(String oldConsumerTag, String newConsumerTag) {
            synchronized (lock) {
                if (recordedOnAnotherChannel(newConsumerTag)) {
                    return;
                }
                if (replaceHeldTag(oldConsumerTag, newConsumerTag)) {
                    reRegistered = true;
                } else if (retired.remove(oldConsumerTag)) {
                    // Retired while this recovery ran, and registered again by it
                    retired.add(newConsumerTag);
                }
            }
        }

        @Override
        public void handleRecovery(Recoverable recoverable) {
            String cleared = null;
            synchronized (lock) {
                if (isRecovering()) {
                    recoveryCount++;
                }
                startWatchingRecovery();
                String tag = tagAtStart;
                tagAtStart = null;
                if (tag != null && !reRegistered && replaceHeldTag(tag, null)) {
                    // The client keeps its record of the consumer, and the callbacks with it, until a cancel removes it
                    retired.add(tag);
                    cleared = tag;
                }
                String held = consumerTag.get();
                for (String recorded : recordedOnChannel()) {
                    if (!recorded.equals(held)) {
                        retired.add(recorded);
                    }
                }
            }
            if (cleared != null) {
                log.info("The connection under queue \"{}\" recovered without registering consumer \"{}\" again, which is "
                        + "what turning topology recovery off means. This source registers a new consumer on its next poll.",
                        queue, cleared);
            }
        }
    }
}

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
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.ConsumerRecoveryListener;
import com.rabbitmq.client.impl.recovery.RecordedConsumer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import static java.util.Objects.requireNonNull;

/**
 * Registers and cancels the consumer of {@code RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource}, and
 * keeps the source's consumer tag true across an automatic connection recovery. Internal, not API.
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
    private boolean detached;
    private @Nullable Runnable removal;
    // Set once attachTo follows a connection. Under lock.
    private @Nullable Registration registration;
    // Raised when a recovery starts and again when it ends, so it is odd while one runs, and a change across a call to
    // the channel means a recovery overlapped that call. Under lock.
    private long recoveryCount;
    // Consumers the source no longer wants and has not yet seen cancelled. Under lock.
    private final Set<String> retired = new LinkedHashSet<>();
    // When cancelRetired first found the channel open during the current recovery, and whether it has warned about
    // that recovery. Under lock.
    private boolean openDuringRecovery;
    private long openDuringRecoverySinceNanos;
    private boolean warnedAboutRecovery;
    // See unconfirmedReplay(). Under lock.
    private @Nullable String unconfirmedReplay;
    // Whether consume() waits for basicConsume, and the broker cancels that came in meanwhile. Under lock.
    private boolean consuming;
    private final Set<String> cancelledWhileConsuming = new LinkedHashSet<>();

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
     * Starts following the recoveries of {@code connection}. Does nothing unless it is the client's own
     * {@link AutorecoveringConnection}, since no other connection calls the listeners this needs, and nothing after
     * {@link #detach()}. It has to be the connection the source was built with. The one a channel reports through
     * {@link Channel#getConnection()} is the plain connection underneath, which never calls a recovery listener.
     * <p>
     * Logs at {@code warn} when {@code connection} is not an {@code AutorecoveringConnection} but it or
     * {@code channel} recovers, as a {@code Connection} that wraps an {@code AutorecoveringConnection} does. With
     * topology recovery turned off, the source then stops consuming after a recovery.
     *
     * @param channel The channel the source consumes on, created from {@code connection}. Every consumer the client
     *                records on it counts as the source's.
     */
    public void attachTo(Connection connection, Channel channel) {
        requireNonNull(connection, "connection cannot be null");
        requireNonNull(channel, "channel cannot be null");
        if (!(connection instanceof AutorecoveringConnection recovering)) {
            if (connection instanceof Recoverable || channel instanceof Recoverable) {
                log.warn("The connection of the source on queue \"{}\" recovers, but it is a {} rather than the client's own "
                        + "AutorecoveringConnection, so the source can't follow its recoveries. With topology recovery turned "
                        + "off, the source stops consuming after a recovery. Build the source with the "
                        + "AutorecoveringConnection itself.", queue, connection.getClass().getName());
            }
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
     * Registers the source's consumer by calling {@code basicConsume}, and holds the tag it returns. Does nothing while
     * a recovery runs, once a replay is unconfirmed, or while the source holds or has retired a consumer, so the
     * source never has two. When the client records a consumer on the source's channel while the source holds none,
     * this registers nothing and has the source reopen its channel the same way an unconfirmed replay does. A broker cancel that comes
     * in before {@code basicConsume} returns retires the tag it returns. The lock is not held across
     * {@code basicConsume}, so a recovery can start between the check and the call. With topology recovery on, the client may then replay the new consumer's tag on the same channel. The
     * broker answers with a 530 connection close and a second recovery registers a consumer again. Unacknowledged
     * deliveries go back on their queues and are delivered again, and no event is lost. Holding the lock across the
     * call would avoid the close, see issue 1354.
     * <p>
     * The source never holds the tag of a call that a recovery overlapped. The client records the consumer before
     * {@code basicConsume} returns, so the recovery may register it again, under a new tag. The source retires the
     * returned tag and every consumer the client records on the source's channel, and the next
     * {@link #cancelRetired(Channel)} cancels them. When a recovery that started topology recovery ends, and the client
     * records a consumer on the source's channel that it didn't report registered again under its current tag, the
     * replay is unconfirmed, see {@link #unconfirmedReplay()}, and the source registers nothing more on that channel.
     * That also has the source reopen its channel when the client recorded the consumer after topology recovery read its records and before the
     * recovery ended, although nothing registered it again.
     * <p>
     * A {@link ChannelContinuationTimeoutException} from {@code basicConsume} is thrown with no tag held, and the
     * broker may have registered the consumer anyway. The source closes its channel before it calls this again.
     */
    public void consume(Consume basicConsume) throws IOException {
        consume(() -> true, basicConsume);
    }

    /**
     * Does what {@link #consume(Consume)} does, and also nothing unless {@code admitted} says so, read in the same lock
     * section as the checks there. {@code RabbitMqConsumeChannel} passes whether the channel is still the current one
     * and open, so a broker cancel that retires it under this lock never races the check. {@code admitted} must not
     * wait.
     */
    public void consume(BooleanSupplier admitted, Consume basicConsume) throws IOException {
        requireNonNull(admitted, "admitted cannot be null");
        requireNonNull(basicConsume, "basicConsume cannot be null");
        long before;
        String unaccounted = null;
        synchronized (lock) {
            if (!admitted.getAsBoolean() || isRecovering() || unconfirmedReplay != null || consumerTag.get() != null
                    || !retired.isEmpty()) {
                return;
            }
            Set<String> recorded = recordedOnChannel();
            if (!recorded.isEmpty()) {
                // Cancelling a consumer the source lost track of could leave it at the broker, see unconfirmedReplay()
                unaccounted = recorded.iterator().next();
                unconfirmedReplay = unaccounted;
            }
            before = recoveryCount;
            consuming = unaccounted == null;
            cancelledWhileConsuming.clear();
        }
        if (unaccounted != null) {
            log.error("The client records consumer \"{}\" on the channel of the source on queue \"{}\", and the source "
                    + "holds no consumer. This source closes its channel and opens a new one once it has handled what it "
                    + "holds, and RabbitMQ delivers again every delivery it had not acknowledged.", unaccounted, queue);
            return;
        }
        String tag;
        try {
            tag = basicConsume.consume();
        } catch (Throwable e) {
            synchronized (lock) {
                consuming = false;
                cancelledWhileConsuming.clear();
            }
            throw e;
        }
        // One lock section from clearing consuming to holding or retiring the tag, so no broker cancel or recovery
        // callback runs between them
        synchronized (lock) {
            consuming = false;
            boolean cancelled = cancelledWhileConsuming.contains(tag);
            cancelledWhileConsuming.clear();
            if (recoveryCount == before) {
                if (cancelled) {
                    // The broker cancelled the consumer before this call returned
                    retired.add(tag);
                } else {
                    consumerTag.set(tag);
                }
                return;
            }
            // A recovery that started mid-call can replay this tag on the same channel, which makes the broker close
            // the connection (issue 1354). The client records the consumer before this call returns, and a replay can
            // give it a new tag, so every consumer the client records on the channel is retired. handleRecovery has
            // checked those it recorded by the end of a recovery, or checks them when the running one ends
            retired.add(tag);
            retired.addAll(recordedOnChannel());
        }
        log.debug("A connection recovery under queue \"{}\" started while consumer \"{}\" was being registered. This "
                + "source cancels that consumer and registers a new one on its next polls.", queue, tag);
    }

    // Under lock. Empty until attachTo follows a connection.
    private Set<String> recordedOnChannel() {
        return registration == null ? Set.of() : registration.recordedOnChannel();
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
     * Retires {@code tag} like {@link #retire(String)} when the source holds it or has retired it and not yet seen it
     * cancelled. When {@link #consume(Consume)} waits for the call that may return {@code tag}, that call retires it
     * once it returns. Does nothing for any other tag. A consumer's {@code handleCancel} calls this for a broker cancel,
     * and since it takes no lock the source holds across a call to the broker, it never waits for one.
     *
     * @return Whether {@code tag} is retired.
     */
    public boolean retireIfOwned(String tag) {
        return retireIfOwned(tag, () -> {
        });
    }

    /**
     * Runs {@code fence} and then does what {@link #retireIfOwned(String)} does, both under one lock. The source
     * passes the fence of the consumer the broker cancelled, which holds back every acknowledgement for that
     * consumer's deliveries, also when the source had already forgotten {@code tag}. The broker may have put those
     * deliveries back on the queue. {@code fence} must not wait.
     */
    public boolean retireIfOwned(String tag, Runnable fence) {
        requireNonNull(tag, "tag cannot be null");
        requireNonNull(fence, "fence cannot be null");
        synchronized (lock) {
            fence.run();
            if (replaceHeldTag(tag, null) || retired.contains(tag)) {
                retired.add(tag);
                return true;
            }
            if (consuming) {
                cancelledWhileConsuming.add(tag);
            }
            return false;
        }
    }

    /**
     * Follows {@code channel} from now on, the channel the source opened to replace the one it closed. Closing that
     * one removed every consumer on it, so this forgets the held tag, every retired consumer and an unconfirmed
     * replay. The source calls it only once {@link #recoveries()} shows no recovery ran across the close.
     */
    public void switchTo(Channel channel) {
        requireNonNull(channel, "channel cannot be null");
        synchronized (lock) {
            if (registration != null) {
                registration.channel = channel;
            }
            consumerTag.set(null);
            retired.clear();
            unconfirmedReplay = null;
            consuming = false;
            cancelledWhileConsuming.clear();
        }
    }

    /**
     * A count that is odd while a recovery runs and changes with every start and end of one, so the source can tell
     * whether a recovery overlapped a call to the channel.
     */
    public long recoveries() {
        synchronized (lock) {
            return recoveryCount;
        }
    }

    // The lock every method here takes. RabbitMqConsumeChannel moves its channel's state under it too, so a broker
    // cancel's fence and a consumer registration's admission never interleave.
    Object lock() {
        return lock;
    }

    /**
     * Does what {@link #cancelRetired(Channel, Cancelled)} does, without telling anyone it forgot a consumer.
     */
    public boolean cancelRetired(Channel channel) throws IOException {
        return cancelRetired(channel, () -> {
        });
    }

    /**
     * Cancels every retired consumer on {@code channel}. Does nothing while a recovery runs, or once a replay is
     * unconfirmed, see {@link #unconfirmedReplay()}.
     * <p>
     * A consumer is forgotten once a cancel that no recovery overlapped returns, or fails with a
     * {@link ShutdownSignalException}, with an {@link IOException} caused by one, or with the {@code IOException} the
     * client throws for a tag it has no consumer for. In each of those the client no longer has the consumer, or the
     * channel it was on is closing. Any other failure, an {@code IOException} from a {@code TrafficListener} written in
     * Kotlin say, may leave the consumer registered and is thrown with the consumer kept retired. The source then
     * stops and closes its channel.
     * <p>
     * A {@link ChannelContinuationTimeoutException} is thrown with the consumer kept retired, and the source closes its
     * channel before it calls this again. The client may have taken the broker's reply after the wait gave up, so the
     * consumer may be gone without the broker having put its deliveries back, and a later cancel would fail with the
     * client's {@code Unknown consumerTag} as if the broker had cancelled it.
     *
     * <p>
     * Calls {@code cancelled} for every consumer it forgets, right after the cancel returned or failed.
     *
     * @return {@code true} when no retired consumer is left.
     * @throws IOException The failure of a cancel after which the consumer may still be registered.
     */
    public boolean cancelRetired(Channel channel, Cancelled cancelled) throws IOException {
        requireNonNull(channel, "channel cannot be null");
        requireNonNull(cancelled, "cancelled cannot be null");
        List<String> toCancel;
        long before;
        synchronized (lock) {
            // An unconfirmed replay may have left a consumer at the broker that the client has no record of, so an
            // Unknown consumerTag would prove nothing
            if (!isRecovering() && unconfirmedReplay != null) {
                return retired.isEmpty();
            }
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
            boolean elsewhere;
            synchronized (lock) {
                elsewhere = registration != null && registration.recordedOnAnotherChannel(tag);
                if (elsewhere) {
                    retired.remove(tag);
                }
            }
            if (elsewhere) {
                // The client deletes its record of a tag before it asks the channel, so cancelling it here would erase
                // the record of the other channel's consumer and leave that consumer unrecovered after a disconnect
                log.debug("Consumer \"{}\" on queue \"{}\" is recorded on another channel now, so this source forgets it "
                        + "without cancelling it.", tag, queue);
                continue;
            }
            Throwable failure = null;
            try {
                channel.basicCancel(tag);
            } catch (Throwable e) {
                failure = e;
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
            }
            cancelled.cancelled();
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
        return isUnknownTag(failure) || failure instanceof IOException && failure.getCause() instanceof ShutdownSignalException;
    }

    private static boolean isUnknownTag(@Nullable Throwable failure) {
        return failure instanceof IOException && UNKNOWN_CONSUMER_TAG.equals(failure.getMessage());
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
     * Told about a consumer {@link #cancelRetired(Channel, Cancelled)} forgot.
     */
    @FunctionalInterface
    public interface Cancelled {
        void cancelled();
    }

    /**
     * The {@code basicConsume} call {@link #consume(Consume)} makes.
     */
    @FunctionalInterface
    public interface Consume {
        String consume() throws IOException;
    }

    /**
     * A consumer on the source's channel that the source can't confirm, or {@code null}. Set when the client started
     * topology recovery and finished the recovery without reporting a consumer it records on that channel registered
     * again under its current tag, which happens when a {@code basicConsume} times out during the replay. The
     * broker may then hold a consumer the client has no record of. That includes the consumer of a
     * {@link #consume(Consume)} call that a recovery started during. Set too when {@code consume} finds a consumer
     * recorded on that channel while the source holds none. The source then closes its channel, which removes every
     * consumer on it, and opens a new one, see {@link #switchTo(Channel)}.
     */
    public @Nullable String unconfirmedReplay() {
        synchronized (lock) {
            return unconfirmedReplay;
        }
    }

    private final class Registration implements RecoveryListener, ConsumerRecoveryListener {
        // The tag the source held when the recovery started, and whether the client re-registered it since. Under lock.
        private @Nullable String tagAtStart;
        private boolean reRegistered;
        // Whether the client started topology recovery. Under lock.
        private boolean topologyRecoveryStarted;
        // The tags the client reported in the running recovery for the consumers on the source's channel. Under lock.
        private final Set<String> replayed = new HashSet<>();
        private final AutorecoveringConnection connection;
        // Replaced by switchTo. Under lock.
        private Channel channel;

        private Registration(AutorecoveringConnection connection, Channel channel) {
            this.connection = connection;
            this.channel = channel;
        }

        // Under lock. The consumers the client records on the source's channel, under the tags the client has for them
        // now. Each source consumes on a channel of its own, so these are the source's consumers, whatever their tags.
        // Topology recovery replays only those, and a replay that fails keeps its record.
        private Set<String> recordedOnChannel() {
            Map<String, RecordedConsumer> recorded = connection.getRecordedConsumers();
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

        // Under lock
        private boolean recordedOnAnotherChannel(String tag) {
            RecordedConsumer recorded = connection.getRecordedConsumers().get(tag);
            return recorded != null && recorded.getChannel() != channel;
        }

        @Override
        public void handleRecoveryStarted(Recoverable recoverable) {
            synchronized (lock) {
                if (!isRecovering()) {
                    recoveryCount++;
                }
                startWatchingRecovery();
                reRegistered = false;
                tagAtStart = consumerTag.get();
                topologyRecoveryStarted = false;
                replayed.clear();
            }
        }

        @Override
        public void handleTopologyRecoveryStarted(Recoverable recoverable) {
            // The client calls this only when topology recovery is turned on
            synchronized (lock) {
                topologyRecoveryStarted = true;
            }
        }

        @Override
        public void consumerRecovered(String oldConsumerTag, String newConsumerTag) {
            // The listener is connection wide, so this is also called for every other consumer on the connection. The
            // client moves its record to the new tag before it calls this.
            synchronized (lock) {
                RecordedConsumer recorded = connection.getRecordedConsumers().get(newConsumerTag);
                if (recorded == null || recorded.getChannel() != channel) {
                    return;
                }
                replayed.add(newConsumerTag);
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
            String unconfirmed = null;
            synchronized (lock) {
                if (isRecovering()) {
                    recoveryCount++;
                }
                startWatchingRecovery();
                String tag = tagAtStart;
                tagAtStart = null;
                // The client's basicCancel deletes its record of the consumer before it writes the cancel, so a cancel
                // still running when the recovery started has no record to replay
                Set<String> recorded = recordedOnChannel();
                Set<String> unreported = new LinkedHashSet<>(recorded);
                unreported.removeAll(replayed);
                if (topologyRecoveryStarted && !unreported.isEmpty()) {
                    // The replay may have registered the consumer at the broker after its basicConsume timed out. The
                    // tag stays held, so no poll registers a second consumer before the source closes the channel.
                    if (unconfirmedReplay == null) {
                        unconfirmedReplay = unreported.iterator().next();
                        unconfirmed = unconfirmedReplay;
                    }
                } else if (tag != null && !reRegistered && replaceHeldTag(tag, null)) {
                    // The client keeps its record of the consumer, and the callbacks with it, until a cancel removes it
                    retired.add(tag);
                    cleared = tag;
                }
                // Every consumer on the channel is one the source holds or has retired, including the consumer of a
                // basicConsume that hasn't returned yet
                String held = consumerTag.get();
                for (String recordedTag : recorded) {
                    if (!recordedTag.equals(held)) {
                        retired.add(recordedTag);
                    }
                }
            }
            if (unconfirmed != null) {
                log.error("The connection under queue \"{}\" recovered, and topology recovery didn't report consumer \"{}\" "
                        + "registered again. Its basicConsume may have timed out after the broker registered it. This source "
                        + "closes its channel and opens a new one once it has handled what it holds, and RabbitMQ delivers "
                        + "again every delivery it had not acknowledged.", queue, unconfirmed);
            }
            if (cleared != null) {
                log.info("The connection under queue \"{}\" recovered without registering consumer \"{}\" again, which is "
                        + "what turning topology recovery off means. This source registers a new consumer on its next poll.",
                        queue, cleared);
            }
        }
    }
}

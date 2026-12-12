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
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ShutdownSignalException;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceException;
import org.slf4j.Logger;

import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * The channel a broker source consumes and acknowledges on, and the one it opens in its place once it stops trusting
 * it. Shared between {@code RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource} rather than written twice.
 * Internal, not API.
 * <p>
 * Every delivery the broker hands the source is handled, and acknowledged only on a channel the source still trusts.
 * The source stops trusting its channel when the broker cancels its consumer, when a consumer registration or cancel
 * goes unanswered, and when it can't confirm which consumers the channel holds. It then never pauses handling.
 * {@link #retire(Generation)} holds back every acknowledgement on the channel, the worker handles what it holds, and
 * {@link #reopenOnceDrained()} closes the channel and opens a new one. After a broker cancel the worker drops the
 * delivery it holds instead of trying it again, see {@link RabbitMqSourceWorker.Intake#consumer}. The broker delivers
 * again every delivery the source had not acknowledged. The source stops only when the broker closed the channel for
 * good, or after {@link #MAX_REOPENS_IN_A_ROW} reopens with no consumer registration answered in between.
 * <p>
 * Each channel the source consumes on is one {@link Generation}. A generation is open, then retired once the source
 * stops trusting it, then closed. Once the source is built, only this class closes a generation's channel, and it
 * closes each one once. Every sign that the source can't trust a channel names the generation it came from. This
 * class registers a consumer on a generation, retires it, closes it or replaces it only under the lock of
 * {@link RabbitMqConsumerRecovery}, and only in the state that allows it. No call to the broker runs under that lock.
 * A shutdown of a generation's channel before the poll publishes it reaches the source once the poll does, the same
 * as a shutdown after it.
 * <p>
 * The source registers a consumer only on the current generation while it is open, checked under that lock, where a
 * broker cancel retires the generation too. The poll publishes a new generation and {@link #stop()} reads the current
 * one under that lock as well, so whichever of them runs second closes the new channel. A closed channel is never
 * closed again, since a second close would make the client unregister the channel that took its number since.
 * <p>
 * A broker cancel that the old connection sent before a connection recovery still retires the current generation
 * once. The client keeps one channel object across the recovery, so the source can't tell that cancel from one for
 * the recovered consumer, and the broker delivers again at most {@code prefetchCount} deliveries.
 * <p>
 * The poll calls every method on its own thread, under the lock the source holds across every call to the channel,
 * except {@link #channel()}, {@link #stop()} and {@link Fence#holdsBackAcks()}. {@link #ack(Fence, long)} runs under
 * that lock on the worker thread, and {@link #stop()} runs on whichever thread stops or closes the source.
 */
public final class RabbitMqConsumeChannel {

    /**
     * How many times in a row the source reopens its channel before it stops. Each close hands back what the broker
     * had delivered on the channel, which on a quorum queue can count toward its delivery limit, so a channel that
     * keeps failing must not reopen forever.
     */
    public static final int MAX_REOPENS_IN_A_ROW = 3;

    private final String queue;
    private final Logger log;
    private final int prefetchCount;
    private final RabbitMqSourceWorker worker;
    private final RabbitMqConsumeChannelGuard channelGuard;
    private final RabbitMqConsumerRecovery consumerRecovery;
    private final Consumer<ShutdownSignalException> onShutdown;
    // The consumer recovery's lock. Every state change of a generation, the publication of a new one and stop() run
    // under it, and none of them calls the broker while holding it.
    private final Object monitor;
    // Written under monitor
    private volatile Generation current;
    // Under monitor. Once set no generation is published, and stop() has closed the current one.
    private boolean stopped;
    // The connection the source was built with. Null until attachTo, and for a source made over a channel alone, which
    // can't reopen. Poll thread only.
    private @Nullable Connection connection;
    // Under monitor
    private int reopensInARow;

    /**
     * @param channel    The channel the source starts on.
     * @param onShutdown The source's own reaction to a shutdown of its current channel. A close of a retired channel
     *                   that the application started is the source's own reopen, and never reaches it.
     */
    public RabbitMqConsumeChannel(Channel channel, String queue, Logger log, int prefetchCount, RabbitMqSourceWorker worker,
                                  RabbitMqConsumeChannelGuard channelGuard, RabbitMqConsumerRecovery consumerRecovery,
                                  Consumer<ShutdownSignalException> onShutdown) {
        this.queue = requireNonNull(queue, "queue cannot be null");
        this.log = requireNonNull(log, "log cannot be null");
        this.prefetchCount = prefetchCount;
        this.worker = requireNonNull(worker, "worker cannot be null");
        this.channelGuard = requireNonNull(channelGuard, "channelGuard cannot be null");
        this.consumerRecovery = requireNonNull(consumerRecovery, "consumerRecovery cannot be null");
        this.onShutdown = requireNonNull(onShutdown, "onShutdown cannot be null");
        this.monitor = consumerRecovery.lock();
        Generation first = new Generation(requireNonNull(channel, "channel cannot be null"));
        this.current = first;
        follow(first);
    }

    /**
     * Lets {@link #reopenOnceDrained()} open a new channel on {@code connection}, the connection the source was built
     * with. Without it the source stops where it would have reopened.
     */
    public void attachTo(Connection connection) {
        this.connection = requireNonNull(connection, "connection cannot be null");
    }

    /**
     * Sets the default consumer of {@link RabbitMqConsumeChannelGuard} on the channel the source starts on, see
     * {@link RabbitMqConsumeChannelGuard.Watch#installOn(Channel)}. Call it before the first {@code basicConsume}.
     */
    public void installGuard() {
        Generation first = current;
        first.watch.installOn(first.channel);
    }

    /**
     * The channel the source consumes on now.
     */
    public Channel channel() {
        return current.channel;
    }

    /**
     * The generation the source consumes on now. Only the poll replaces it, so it stays current for the rest of the
     * poll that read it.
     */
    public Generation current() {
        return current;
    }

    /**
     * A new fence for a consumer the source registers on the current channel.
     */
    public Fence newFence() {
        return new Fence(current);
    }

    /**
     * A new fence for a consumer the source registers on {@code generation}.
     */
    public Fence newFence(Generation generation) {
        return new Fence(requireNonNull(generation, "generation cannot be null"));
    }

    /**
     * Stops trusting {@code generation}, unless it is already retired or closed. Every acknowledgement on it is held
     * back from now on, and the source registers no consumer on it.
     */
    public void retire(Generation generation) {
        requireNonNull(generation, "generation cannot be null");
        synchronized (monitor) {
            if (!generation.closed) {
                generation.retired = true;
            }
        }
    }

    /**
     * Whether the source has stopped trusting the current channel, by {@link #retire(Generation)}, a broker cancel, or
     * a close.
     */
    public boolean isRetired() {
        return !current.isOpen();
    }

    /**
     * Why the source has to stop trusting {@code generation}, or {@code null} when nothing says so. Only evidence
     * from {@code generation}'s own channel counts, see {@link RabbitMqConsumeChannelGuard.Watch#stopReason()}.
     */
    public @Nullable String stopReason(Generation generation) {
        return requireNonNull(generation, "generation cannot be null").watch.stopReason();
    }

    /**
     * Registers the source's consumer on {@code generation} through {@link RabbitMqConsumerRecovery#consume}, which
     * admits it only while {@code generation} is the current one and open. That check runs in the same lock section
     * as the recovery's own, so a broker cancel that retires {@code generation} either comes before it and nothing
     * registers, or comes after it and fences the new consumer's deliveries. An answered registration on an open
     * generation starts the count toward {@link #MAX_REOPENS_IN_A_ROW} again.
     */
    public void consume(Generation generation, RabbitMqConsumerRecovery.Consume basicConsume) throws IOException {
        requireNonNull(generation, "generation cannot be null");
        requireNonNull(basicConsume, "basicConsume cannot be null");
        consumerRecovery.consume(() -> generation == current && generation.isOpen(), () -> {
            String registered = basicConsume.consume();
            synchronized (monitor) {
                if (generation == current && generation.isOpen()) {
                    reopensInARow = 0;
                }
            }
            return registered;
        });
    }

    /**
     * Acknowledges {@code deliveryTag} on the channel it arrived on, unless {@code fence} holds acknowledgements back.
     *
     * @return {@code false} when nothing was sent, since the broker delivers the message again.
     * @throws RabbitMqSourceException caused by the {@link IOException} the client threw, the same as
     *                                 {@code RabbitMqDeliveryFailureAction#ack(long)}.
     */
    public boolean ack(Fence fence, long deliveryTag) {
        requireNonNull(fence, "fence cannot be null");
        if (fence.holdsBackAcks()) {
            log.debug("Not acknowledging delivery tag {} on queue \"{}\", since this source no longer trusts the channel "
                    + "it arrived on. RabbitMQ delivers it again.", deliveryTag, queue);
            return false;
        }
        try {
            fence.generation.channel.basicAck(deliveryTag, false);
            return true;
        } catch (IOException e) {
            throw new RabbitMqSourceException("Failed to acknowledge delivery tag " + deliveryTag, e);
        }
    }

    /**
     * Closes the current channel, unless it is closed already, and has every later reopen close the channel it opens
     * rather than consume on it. Safe to call more than once and from any thread. A failed close is logged, see
     * {@link RabbitMqConsumeChannelGuard#closeChannel(Channel)}, and never tried again.
     */
    public void stop() {
        closeOnce(stopAndTakeCurrent());
    }

    /**
     * Closes the current channel as {@link #stop()} does, for the source's own {@code close()}. A channel that has
     * already shut down, an {@link IOException} and a {@link TimeoutException} are ignored, and any other failure of
     * the close is thrown to the caller. The channel is never closed again either way.
     */
    public void close() {
        Generation last = stopAndTakeCurrent();
        if (!markClosed(last)) {
            return;
        }
        try {
            last.channel.close();
        } catch (IOException | ShutdownSignalException | TimeoutException ignored) {
            // Best effort, as RabbitMqCloudEventSink#close closes its channel
        }
    }

    private Generation stopAndTakeCurrent() {
        synchronized (monitor) {
            stopped = true;
            return current;
        }
    }

    /**
     * What {@link #reopenOnceDrained()} did.
     */
    public enum Reopen {
        /**
         * Nothing yet. The worker still holds a delivery, a recovery runs or ran across the close, the new channel
         * failed to open, or the source stopped meanwhile. The next poll tries again.
         */
        NOT_YET,
        /**
         * The source consumes on a new channel from now on.
         */
        REOPENED,
        /**
         * The source has to stop. It can't reopen, has reopened {@link #MAX_REOPENS_IN_A_ROW} times in a row, or the
         * broker didn't answer the close.
         */
        STOP
    }

    /**
     * Closes the retired channel once the worker holds nothing, and opens a new one the way the builder opened the
     * first. The close puts back every delivery the source had not acknowledged and removes every consumer on the
     * channel at the broker. Once the retired channel is closed, a later call only tries again to open a new one. The
     * new channel gets a consumer only on a later poll, so two never run at once.
     */
    public Reopen reopenOnceDrained() {
        Generation retired = current;
        if (!worker.isIdle()) {
            return Reopen.NOT_YET;
        }
        Connection reopenOn = connection;
        if (reopenOn == null) {
            log.error("The source on queue \"{}\" can't open a new channel, since it was made over a channel alone.", queue);
            return Reopen.STOP;
        }
        int reopens = reopensInARow();
        if (reopens >= MAX_REOPENS_IN_A_ROW) {
            log.error("The source on queue \"{}\" has opened a new channel {} times in a row without a consumer registration "
                    + "being answered.", queue, reopens);
            return Reopen.STOP;
        }
        long before = consumerRecovery.recoveries();
        if (before % 2 != 0) {
            return Reopen.NOT_YET;
        }
        if (!retired.closed) {
            if (!closeOnce(retired)) {
                return Reopen.STOP;
            }
            if (consumerRecovery.recoveries() != before) {
                // The next poll waits for the recovery to end and only opens a new channel, since closing a closed
                // channel again could unregister another channel that took its number
                return Reopen.NOT_YET;
            }
        }
        worker.forget(retired.channel);
        Channel opened;
        try {
            Optional<Channel> channel = reopenOn.openChannel();
            if (channel.isEmpty()) {
                log.warn("No channel number was available to reopen the channel of the source on queue \"{}\". Trying "
                        + "again on the next poll.", queue);
                return Reopen.NOT_YET;
            }
            opened = channel.get();
        } catch (IOException | RuntimeException e) {
            log.warn("Failed to open a new channel for the source on queue \"{}\". Trying again on the next poll.", queue, e);
            return Reopen.NOT_YET;
        }
        Generation next = new Generation(opened);
        try {
            opened.basicQos(prefetchCount);
            worker.discardOnShutdown(opened);
            next.watch.installOn(opened);
            follow(next);
        } catch (IOException | RuntimeException e) {
            log.warn("Failed to set up a new channel for the source on queue \"{}\". Trying again on the next poll.", queue, e);
            closeOnce(next);
            worker.forget(opened);
            return Reopen.NOT_YET;
        }
        boolean published;
        @Nullable ShutdownSignalException shutBeforePublication = null;
        synchronized (monitor) {
            published = !stopped;
            if (published) {
                consumerRecovery.switchTo(opened);
                current = next;
                reopensInARow++;
                shutBeforePublication = next.shutdown;
            }
        }
        if (!published) {
            // stop() came first and closed the retired channel, so the new one is this poll's to close
            closeOnce(next);
            worker.forget(opened);
            return Reopen.NOT_YET;
        }
        if (shutBeforePublication != null) {
            log.warn("The new channel of the source on queue \"{}\" shut down before the source consumed on it.", queue);
            report(next, shutBeforePublication);
            return Reopen.REOPENED;
        }
        log.info("The source on queue \"{}\" closed its channel and consumes on a new one. RabbitMQ delivers again every "
                + "delivery it had not acknowledged.", queue);
        return Reopen.REOPENED;
    }

    private int reopensInARow() {
        synchronized (monitor) {
            return reopensInARow;
        }
    }

    // Moves generation to closed under the monitor, and closes its channel outside it, at most once. A failed close
    // leaves it closed too, since the client forgets the channel in its own cleanup either way.
    private boolean closeOnce(Generation generation) {
        return !markClosed(generation) || channelGuard.closeChannel(generation.channel);
    }

    // Whether this call moved generation to closed, so its caller is the one that closes the channel
    private boolean markClosed(Generation generation) {
        synchronized (monitor) {
            if (generation.closed) {
                return false;
            }
            generation.closed = true;
            return true;
        }
    }

    // Records every shutdown on generation, and reports it once generation is current. The poll publishes a generation
    // under monitor and reports what was recorded before, so a shutdown is reported once whichever comes first. The
    // client calls a listener added to a channel that has already shut down at once.
    private void follow(Generation generation) {
        generation.channel.addShutdownListener(cause -> {
            boolean published;
            synchronized (monitor) {
                generation.shutdown = cause;
                published = generation == current;
            }
            if (published) {
                report(generation, cause);
            }
        });
    }

    private void report(Generation generation, ShutdownSignalException cause) {
        // The source's own close of a channel it retired. A close by the broker still counts.
        if (generation.retired && cause.isInitiatedByApplication()) {
            return;
        }
        onShutdown.accept(cause);
    }

    /**
     * One channel the source consumes on, from the moment it opens until the source closes it. Open, then retired
     * once the source stops trusting it, then closed, or closed straight from open when the source stops. Moves only
     * forward, and only under the consumer recovery's lock.
     */
    public final class Generation {
        private final Channel channel;
        // Its own default consumer, so a late delivery from an earlier channel never counts against this generation
        private final RabbitMqConsumeChannelGuard.Watch watch;
        // Both only ever raised, under monitor. Retired without closed is the retired state.
        private volatile boolean retired;
        private volatile boolean closed;
        // The last shutdown of the channel, under monitor
        private @Nullable ShutdownSignalException shutdown;

        private Generation(Channel channel) {
            this.channel = channel;
            this.watch = channelGuard.newWatch();
        }

        /**
         * The channel of this generation.
         */
        public Channel channel() {
            return channel;
        }

        private boolean isOpen() {
            return !retired && !closed;
        }
    }

    /**
     * Holds back the acknowledgements of one consumer's deliveries once the broker cancelled it, or once the source
     * stopped trusting its channel.
     */
    public final class Fence {
        private final Generation generation;
        // Only ever raised
        private volatile boolean raised;

        private Fence(Generation generation) {
            this.generation = generation;
        }

        /**
         * Holds back every acknowledgement for this consumer, and retires the generation it was registered on, never
         * a later one. Called under the recovery lock from the consumer's {@code handleCancel}, so it never waits.
         */
        public void raise() {
            raised = true;
            retire(generation);
        }

        /**
         * Whether an acknowledgement for this consumer's delivery must not be sent.
         */
        public boolean holdsBackAcks() {
            return raised || !generation.isOpen() || generation != current;
        }
    }
}

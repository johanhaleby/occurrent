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
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * The channel a broker source consumes and acknowledges on, and the one it opens in its place once it stops trusting
 * it. Shared between {@code RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource} rather than written twice.
 * Internal, not API.
 * <p>
 * Every delivery the broker hands the source is handled, and acknowledged only on a channel the source still trusts.
 * The source stops trusting its channel when the broker cancels its consumer, when a consumer registration or cancel
 * goes unanswered, and when it can't confirm which consumers the channel holds. It then never drops a delivery and
 * never pauses handling. {@link #retire()} holds back every acknowledgement on the channel, the worker handles what it
 * holds, and {@link #reopenOnceDrained(BooleanSupplier)} closes the channel and opens a new one. The broker delivers
 * again every delivery the source had not acknowledged. The source stops only when the broker closed the channel for
 * good, or after {@link #MAX_REOPENS_IN_A_ROW} reopens with no consumer registration answered in between.
 * <p>
 * Every method but {@link #channel()} and {@link Fence#holdsBackAcks()} runs under the lock the source holds across
 * every call to the channel. {@link #ack(Fence, long)} runs under it on the worker thread, the others on the poll
 * thread.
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
    private volatile Generation current;
    // The connection the source was built with. Null until attachTo, and for a source made over a channel alone, which
    // can't reopen. Poll thread only.
    private @Nullable Connection connection;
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
        this.current = follow(requireNonNull(channel, "channel cannot be null"));
    }

    /**
     * Lets {@link #reopenOnceDrained(BooleanSupplier)} open a new channel on {@code connection}, the connection the
     * source was built with. Without it the source stops where it would have reopened.
     */
    public void attachTo(Connection connection) {
        this.connection = requireNonNull(connection, "connection cannot be null");
    }

    /**
     * The channel the source consumes on now.
     */
    public Channel channel() {
        return current.channel;
    }

    /**
     * A new fence for a consumer the source registers on the current channel.
     */
    public Fence newFence() {
        return new Fence(current);
    }

    /**
     * Stops trusting the current channel. Every acknowledgement on it is held back from now on, and the source
     * registers and cancels no consumer on it.
     */
    public void retire() {
        current.retired = true;
    }

    /**
     * Whether the source has stopped trusting the current channel, by {@link #retire()} or a broker cancel.
     */
    public boolean isRetired() {
        return current.retired;
    }

    /**
     * Records that a consumer registration on the current channel was answered, which starts the count toward
     * {@link #MAX_REOPENS_IN_A_ROW} again.
     */
    public void consumeAnswered() {
        reopensInARow = 0;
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
     * What {@link #reopenOnceDrained(BooleanSupplier)} did.
     */
    public enum Reopen {
        /**
         * Nothing yet. The worker still holds a delivery, a recovery runs or ran across the close, or the new channel
         * failed to open. The next poll tries again.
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
     * channel at the broker. The new channel gets a consumer only on a later poll, so two never run at once.
     *
     * @param stopped Read right before the new channel takes over, so a source stopping meanwhile closes it instead.
     */
    public Reopen reopenOnceDrained(BooleanSupplier stopped) {
        Generation retired = current;
        if (!worker.isIdle()) {
            return Reopen.NOT_YET;
        }
        Connection reopenOn = connection;
        if (reopenOn == null) {
            log.error("The source on queue \"{}\" can't open a new channel, since it was made over a channel alone.", queue);
            return Reopen.STOP;
        }
        if (reopensInARow >= MAX_REOPENS_IN_A_ROW) {
            log.error("The source on queue \"{}\" has opened a new channel {} times in a row without a consumer registration "
                    + "being answered.", queue, reopensInARow);
            return Reopen.STOP;
        }
        long before = consumerRecovery.recoveries();
        if (before % 2 != 0) {
            return Reopen.NOT_YET;
        }
        if (!channelGuard.closeChannel(retired.channel)) {
            return Reopen.STOP;
        }
        if (consumerRecovery.recoveries() != before) {
            // A recovery may have reopened the channel. The next poll closes it again.
            return Reopen.NOT_YET;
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
        Generation next;
        try {
            opened.basicQos(prefetchCount);
            worker.discardOnShutdown(opened);
            channelGuard.installOn(opened);
            next = follow(opened);
        } catch (IOException | RuntimeException e) {
            log.warn("Failed to set up a new channel for the source on queue \"{}\". Trying again on the next poll.", queue, e);
            channelGuard.closeChannel(opened);
            return Reopen.NOT_YET;
        }
        if (stopped.getAsBoolean()) {
            channelGuard.closeChannel(opened);
            return Reopen.NOT_YET;
        }
        consumerRecovery.switchTo(opened);
        channelGuard.clearStopReason();
        current = next;
        reopensInARow++;
        log.info("The source on queue \"{}\" closed its channel and consumes on a new one. RabbitMQ delivers again every "
                + "delivery it had not acknowledged.", queue);
        return Reopen.REOPENED;
    }

    private Generation follow(Channel channel) {
        Generation generation = new Generation(channel);
        channel.addShutdownListener(cause -> {
            // The source's own close of a channel it retired. A close by the broker still counts.
            if (generation != current || generation.retired && cause.isInitiatedByApplication()) {
                return;
            }
            onShutdown.accept(cause);
        });
        return generation;
    }

    private static final class Generation {
        private final Channel channel;
        // Only ever raised
        private volatile boolean retired;

        private Generation(Channel channel) {
            this.channel = channel;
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
         * Holds back every acknowledgement for this consumer, and retires its channel. Called under the recovery lock
         * from the consumer's {@code handleCancel}, so it never waits.
         */
        public void raise() {
            raised = true;
            generation.retired = true;
        }

        /**
         * Whether an acknowledgement for this consumer's delivery must not be sent.
         */
        public boolean holdsBackAcks() {
            return raised || generation.retired || generation != current;
        }
    }
}

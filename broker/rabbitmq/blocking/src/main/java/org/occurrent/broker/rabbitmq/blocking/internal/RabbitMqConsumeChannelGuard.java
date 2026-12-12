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

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownSignalException;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import java.io.IOException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;

/**
 * Keeps a delivery for a consumer the client has no record of from shutting down the connection the source shares
 * with other sources, and tells the source to reopen its channel when one arrives. Internal, not API.
 * <p>
 * The client loses track of a consumer the broker registered when the reply to a {@code basicConsume} arrives after the
 * call timed out, the source's own call or the one topology recovery makes. A delivery for that consumer then reaches
 * the channel's default consumer. With none set, the client throws on the thread that reads from the socket and shuts
 * down the whole connection, and every source on it with it.
 * <p>
 * {@link Watch#installOn(Channel)} sets a default consumer that leaves such a delivery unacknowledged and records a
 * reason on that channel's own watch. The source then closes its channel, which puts every unacknowledged delivery
 * back on the queue and removes every consumer on the channel at the broker, and opens a new one. It never sends a
 * negative acknowledgement with requeue, since the broker would hand the delivery straight back to the consumer the
 * client cannot cancel. It ignores a broker cancel for a consumer the client has no record of.
 * <p>
 * A recovered channel has no default consumer, so this sets a new one from the channel's own recovery listener, which
 * the client calls before topology recovery registers any consumer on the recovered channel.
 */
public final class RabbitMqConsumeChannelGuard {

    private final String queue;
    private final Logger log;
    private final @Nullable RabbitMqConsumerRecovery consumerRecovery;

    /**
     * @param queue            The queue the source consumes from, only used in log messages.
     * @param log              The source's own logger.
     * @param consumerRecovery The source's consumer recovery, whose {@link RabbitMqConsumerRecovery#unconfirmedReplay()}
     *                         {@link Watch#stopReason()} reports too.
     */
    public RabbitMqConsumeChannelGuard(String queue, Logger log, @Nullable RabbitMqConsumerRecovery consumerRecovery) {
        this.queue = requireNonNull(queue, "queue cannot be null");
        this.log = requireNonNull(log, "log cannot be null");
        this.consumerRecovery = consumerRecovery;
    }

    /**
     * A new watch for one channel the source consumes on, with a default consumer of its own. Nothing is set on a
     * channel until {@link Watch#installOn(Channel)}.
     */
    public Watch newWatch() {
        return new Watch();
    }

    /**
     * The default consumer of one channel, and the reason it records. A channel the source opens to replace one it
     * closed gets a new watch, and so does every channel a connection recovery puts underneath it, so a delivery the
     * client calls back late from an earlier channel never counts against the current one.
     */
    public final class Watch {
        // Replaced when a connection recovery puts a new channel underneath, whose default consumer starts with no reason
        private volatile UnknownConsumer latest = new UnknownConsumer();

        private Watch() {
        }

        /**
         * Sets the default consumer on {@code channel}, and a new one on every channel a connection recovery puts
         * underneath it when {@code channel} is {@link Recoverable}. Call it before the first {@code basicConsume}.
         */
        public void installOn(Channel channel) {
            requireNonNull(channel, "channel cannot be null");
            channel.setDefaultConsumer(latest);
            if (channel instanceof Recoverable recoverable) {
                recoverable.addRecoveryListener(new RecoveryListener() {
                    @Override
                    public void handleRecoveryStarted(Recoverable recovered) {
                        // The client calls this once the recovered channel is in place and before any consumer is on it.
                        // A delivery from the channel the recovery replaced still reaches the default consumer before this.
                        UnknownConsumer fresh = new UnknownConsumer();
                        latest = fresh;
                        channel.setDefaultConsumer(fresh);
                    }

                    @Override
                    public void handleRecovery(Recoverable recovered) {
                        channel.setDefaultConsumer(latest);
                    }
                });
            }
        }

        /**
         * Why the source has to close this watch's channel and open a new one, or {@code null} when nothing says so.
         */
        public @Nullable String stopReason() {
            String reason = latest.reason.get();
            if (reason != null || consumerRecovery == null) {
                return reason;
            }
            String unconfirmed = consumerRecovery.unconfirmedReplay();
            return unconfirmed == null ? null : "the source can't confirm consumer \"" + unconfirmed
                    + "\" on its channel, so the broker may hold a consumer the client has no record of";
        }
    }

    /**
     * Closes {@code channel} and logs a failure rather than throwing it. A channel that has already shut down is logged
     * at {@code debug}. Any other failure is logged at {@code error}, since the broker may then not have been told to
     * close the channel. Every delivery the source had not acknowledged then stays unacknowledged at the broker until
     * the connection closes or the broker's {@code consumer_timeout} ends it, and is delivered again after that.
     *
     * @return Whether the channel is closed, by this call or before it.
     */
    public boolean closeChannel(Channel channel) {
        requireNonNull(channel, "channel cannot be null");
        try {
            channel.close();
            return true;
        } catch (IOException | TimeoutException | RuntimeException e) {
            if (isChannelShutdown(e)) {
                log.debug("The channel of the source on queue \"{}\" had already shut down when the source closed it.", queue, e);
                return true;
            }
            log.error("Closing the channel of the source on queue \"{}\" failed, so the broker may not have been told "
                    + "to close it. Every delivery this source had not acknowledged stays unacknowledged until the "
                    + "connection closes or the broker's consumer_timeout ends it, and is delivered again after that.",
                    queue, e);
            return false;
        }
    }

    /**
     * Whether {@code failure} says the channel shut down, a {@link ShutdownSignalException} or an {@link IOException}
     * caused by one. A shutdown ends every call waiting on the channel.
     */
    public static boolean isChannelShutdown(Throwable failure) {
        requireNonNull(failure, "failure cannot be null");
        return failure instanceof ShutdownSignalException
                || failure instanceof IOException && failure.getCause() instanceof ShutdownSignalException;
    }

    private final class UnknownConsumer implements Consumer {
        private final AtomicReference<@Nullable String> reason = new AtomicReference<>();

        @Override
        public void handleDelivery(String consumerTag, Envelope envelope, BasicProperties properties, byte[] body) {
            String unknown = "the broker sent delivery " + envelope.getDeliveryTag() + " to consumer \"" + consumerTag
                    + "\", which the client has no record of";
            if (reason.compareAndSet(null, unknown)) {
                log.error("On queue \"{}\" {}. The delivery stays unacknowledged, and this source closes its channel, which "
                        + "puts it back on the queue, and opens a new one.", queue, unknown);
            }
        }

        @Override
        public void handleCancel(String consumerTag) {
            log.debug("The broker cancelled consumer \"{}\" on queue \"{}\", which the client has no record of.", consumerTag, queue);
        }

        @Override
        public void handleConsumeOk(String consumerTag) {
        }

        @Override
        public void handleCancelOk(String consumerTag) {
        }

        @Override
        public void handleShutdownSignal(String consumerTag, ShutdownSignalException sig) {
        }

        @Override
        public void handleRecoverOk(String consumerTag) {
        }
    }
}

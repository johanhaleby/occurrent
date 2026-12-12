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
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.AMQChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqTeardown;
import org.slf4j.Logger;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeoutException;

import static java.util.Objects.requireNonNull;

/**
 * What a broker source does with a delivery it will not acknowledge, per ADR 133 decision 7. Shared between
 * {@link RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource} rather than written twice.
 * <p>
 * A source calls {@link #publishToParking(BasicProperties, byte[])} under {@link DeliveryFailurePolicy#PARK}, and
 * acknowledges the original with {@link #ack(long)} only once that returns {@code true}. Under
 * {@link DeliveryFailurePolicy#REDELIVER}, and after a park that failed, it calls nothing here. It keeps the delivery
 * unacknowledged and tries it again itself, since a negative acknowledgement puts the delivery behind the ones after it
 * and, on a quorum queue on RabbitMQ 4.0 to 4.2, counts toward the queue's delivery limit.
 * <p>
 * {@link #publishToParking(BasicProperties, byte[])} always parks the delivery's own raw {@code properties} and
 * {@code body}, with {@link RabbitMqDestination#headers() parkingDestination}'s own configured headers layered on
 * top, whether or not the source managed to rebuild a CloudEvent from them. A parked message therefore keeps every
 * AMQP field outside the CloudEvents mapping, a caller-supplied {@code correlationId}, {@code appId} or
 * {@code replyTo} among them, rather than only the attributes
 * {@link RabbitMqCloudEventMapper#toBasicProperties(io.cloudevents.CloudEvent, java.util.Map)} would have rebuilt
 * from a decoded event. Two fields are the exception. The parked copy is always persistent and never expires, so a
 * durable parking queue keeps it across a broker restart. RabbitMQ's own dead-lettering is never used for this, per
 * ADR 133 decision 7: it can discard the message outright with no matching dead-letter exchange, and even with one it
 * republishes without publisher confirms.
 * <p>
 * {@link #apply(long, BasicProperties, byte[])}, {@link #redeliverFailure(long)} and {@link #redeliver(long)} send a
 * negative acknowledgement with requeue. Neither source calls them.
 * <p>
 * {@link AutoCloseable} so a source can own exactly one of these and close it, rather than separately tracking and
 * closing the parking publisher it may have built.
 */
public final class RabbitMqDeliveryFailureAction implements AutoCloseable {

    /**
     * How long a park publish waits for its confirm. Fixed rather than configurable, matching
     * {@link RabbitMqCloudEventSink}'s own default, since a failure policy is a coarse operational choice that does
     * not need its own tunable separate from the sink's.
     */
    private static final Duration PARK_ACKNOWLEDGEMENT_TIMEOUT = Duration.ofSeconds(5);

    private final Channel consumeChannel;
    private final DeliveryFailurePolicy policy;
    private final @Nullable RabbitMqConfirmPublisher parkingPublisher;
    private final @Nullable RabbitMqDestination parkingDestination;
    private final Logger log;

    /**
     * @param consumeChannel   The channel the failing delivery arrived on. Acknowledgement must happen on this exact
     *                         channel.
     * @param policy           What to do with a delivery nothing consumed.
     * @param parkingPublisher Publishes to the parking destination. Required when {@code policy} is
     *                         {@link DeliveryFailurePolicy#PARK}, otherwise ignored.
     * @param parkingDestination The exchange and routing key {@code parkingPublisher} publishes to. Required
     *                         together with {@code parkingPublisher} when {@code policy} is {@code PARK}.
     */
    public RabbitMqDeliveryFailureAction(Channel consumeChannel, DeliveryFailurePolicy policy, @Nullable RabbitMqConfirmPublisher parkingPublisher,
                                          @Nullable RabbitMqDestination parkingDestination, Logger log) {
        this.consumeChannel = requireNonNull(consumeChannel, "consumeChannel cannot be null");
        this.policy = requireNonNull(policy, DeliveryFailurePolicy.class.getSimpleName() + " cannot be null");
        this.parkingPublisher = parkingPublisher;
        this.parkingDestination = parkingDestination;
        this.log = requireNonNull(log, "log cannot be null");
        if (policy == DeliveryFailurePolicy.PARK && (parkingPublisher == null || parkingDestination == null)) {
            throw new IllegalArgumentException("A parkingPublisher and a parkingDestination are both required when the policy is PARK");
        }
    }

    /**
     * Builds the action for {@code policy}, and the {@link RabbitMqConfirmPublisher} it parks through when
     * {@code policy} is {@link DeliveryFailurePolicy#PARK} and {@code parkingDestination} is given. Refuses when
     * {@code policy} is {@code PARK} and {@code parkingDestination} is {@code null}, the same requirement
     * {@link org.occurrent.broker.api.blocking.DeliveryFailurePolicy#PARK}'s own javadoc states. No parking resource
     * is opened at all when {@code policy} is not {@code PARK}, even if {@code parkingDestination} happens to be
     * given anyway, since nothing would ever publish through it.
     */
    public static RabbitMqDeliveryFailureAction create(Connection connection, Channel consumeChannel, DeliveryFailurePolicy policy,
                                                         @Nullable RabbitMqDestination parkingDestination, Logger log) {
        if (policy == DeliveryFailurePolicy.PARK && parkingDestination == null) {
            throw new IllegalStateException("A parkingDestination is required when onDeliveryFailure(PARK) is set");
        }
        if (policy != DeliveryFailurePolicy.PARK) {
            return new RabbitMqDeliveryFailureAction(consumeChannel, policy, null, null, log);
        }
        RabbitMqConfirmPublisher parkingPublisher = new RabbitMqConfirmPublisher(connection, PARK_ACKNOWLEDGEMENT_TIMEOUT);
        try {
            return new RabbitMqDeliveryFailureAction(consumeChannel, policy, parkingPublisher, parkingDestination, log);
        } catch (Throwable e) {
            // The caller gets no action to close, so the publisher made for it is closed here
            try {
                parkingPublisher.close();
            } catch (Throwable closeFailure) {
                RabbitMqTeardown.attachSuppressed(e, closeFailure);
            }
            throw e;
        }
    }

    /**
     * Publishes {@code properties} and {@code body}, the delivery's own raw ones, to the parking destination, with the
     * destination's own configured headers added, and waits for the broker's confirm. The parked copy is persistent
     * and has no expiration, whatever the original had. Acknowledges nothing, so the caller acknowledges the original
     * with {@link #ack(long)} once this returns {@code true}.
     *
     * @return {@code true} once the broker confirmed the publish and did not return it as unroutable. {@code false},
     * after a {@code warn} log line, when the publish failed, was refused, came back unroutable or timed out, and
     * {@code false} without one when the policy is not {@link DeliveryFailurePolicy#PARK}. The caller then keeps the
     * delivery and tries it again.
     */
    public boolean publishToParking(BasicProperties properties, byte[] body) {
        requireNonNull(properties, "properties cannot be null");
        requireNonNull(body, "body cannot be null");
        if (policy != DeliveryFailurePolicy.PARK) {
            return false;
        }
        RabbitMqDestination destination = requireNonNull(parkingDestination);
        BasicProperties parkedProperties = withDestinationHeaders(properties, destination).builder()
                .deliveryMode(2)
                .expiration(null)
                .build();
        try {
            requireNonNull(parkingPublisher).publish(destination.exchange(), destination.routingKey(), parkedProperties, body);
            return true;
        } catch (RuntimeException e) {
            log.warn("Failed to park a delivery nothing consumed to exchange \"{}\" routing key \"{}\".",
                    destination.exchange(), destination.routingKey(), e);
            return false;
        }
    }

    /**
     * Applies this failure action to the delivery {@code deliveryTag} identifies. Under
     * {@link DeliveryFailurePolicy#PARK} it calls {@link #publishToParking(BasicProperties, byte[])} and acknowledges
     * {@code deliveryTag} once that returns {@code true}. Under {@link DeliveryFailurePolicy#REDELIVER}, and after a
     * park that failed, it sends a negative acknowledgement with requeue.
     *
     * @deprecated A negative acknowledgement puts the delivery behind every message after it, and on a quorum queue
     * RabbitMQ 4.0 to 4.2 counts each one toward the queue's delivery limit, 20 by default, after which the broker
     * drops the message. RabbitMQ 4.3 no longer counts a {@code basic.nack} with requeue. Keep the delivery
     * unacknowledged and try it again instead. For {@code PARK}, call {@link #publishToParking(BasicProperties, byte[])}
     * and then {@link #ack(long)} once it returns {@code true}.
     */
    @Deprecated
    public void apply(long deliveryTag, BasicProperties properties, byte[] body) {
        requireNonNull(properties, "properties cannot be null");
        requireNonNull(body, "body cannot be null");
        if (policy == DeliveryFailurePolicy.REDELIVER) {
            redeliverFailure(deliveryTag);
            return;
        }
        park(deliveryTag, properties, body);
    }

    private void park(long deliveryTag, BasicProperties properties, byte[] body) {
        if (!publishToParking(properties, body)) {
            redeliver(deliveryTag);
            return;
        }
        ack(deliveryTag);
        RabbitMqDestination destination = requireNonNull(parkingDestination);
        log.warn("Parked a copy of delivery tag {} to exchange \"{}\" routing key \"{}\" and sent the acknowledgement " +
                "for the original.", deliveryTag, destination.exchange(), destination.routingKey());
    }

    /**
     * The {@link DeliveryFailurePolicy} this action applies. A source reads it to decide between holding a failed
     * delivery and calling {@link #publishToParking(BasicProperties, byte[])}.
     */
    public DeliveryFailurePolicy policy() {
        return policy;
    }

    // A copy of properties with destination's own configured headers added on top of the original ones, so a
    // parking marker (a tenant or reason header, say) reaches the parked message alongside the delivery's own
    // AMQP fields, all of which properties.builder() already carries over unchanged. destination's headers win
    // on a key collision, since RabbitMqDestination's own constructor already reserves the cloudEvents_ prefix
    // against ever colliding with the mapping, so the only collision possible here is a deliberate one.
    private static BasicProperties withDestinationHeaders(BasicProperties properties, RabbitMqDestination destination) {
        if (destination.headers().isEmpty()) {
            return properties;
        }
        Map<String, Object> headers = properties.getHeaders() == null ? new HashMap<>() : new HashMap<>(properties.getHeaders());
        headers.putAll(destination.headers());
        return properties.builder().headers(headers).build();
    }

    /**
     * Acknowledges {@code deliveryTag} on the delivery's own channel. Used for a delivery that succeeded, and once
     * {@link #publishToParking(BasicProperties, byte[])} returned {@code true}.
     * <p>
     * After a connection recovery the client ignores an acknowledgement for a tag issued before it, without
     * throwing, and the broker delivers that message again. Returning normally therefore means the acknowledgement
     * was handed to the client, not that the broker received it.
     */
    public void ack(long deliveryTag) {
        try {
            consumeChannel.basicAck(deliveryTag, false);
        } catch (IOException e) {
            throw new RabbitMqSourceException("Failed to acknowledge delivery tag " + deliveryTag, e);
        }
    }

    /**
     * Whether {@code failure}, thrown by {@link #ack(long)}, or reported to a shutdown listener on the delivery's channel, can
     * mean that the connection under that channel went away and the RabbitMQ client is going to recover it. RabbitMQ
     * puts the delivery back on the queue when the connection drops, and delivers it again once a consumer is
     * registered on the recovered channel. The client registers it with topology recovery turned on, and the source
     * does it on its next poll otherwise. Closing the channel to put the delivery back would take that channel out of
     * recovery for good.
     * <p>
     * A source does not stop for a {@link ShutdownSignalException} this accepts. For an {@link IOException} this
     * accepts, the source stops at its first poll a poll interval or more after the failure, unless the connection
     * dropped after the call, because the frame may not have been sent.
     * <p>
     * True only for a channel that is {@link Recoverable}, as every channel of a connection with automatic recovery
     * enabled is, and then for two failures. One is a {@link ShutdownSignalException}, {@code AlreadyClosedException}
     * included, for the whole connection rather than only the channel, that
     * {@link AutorecoveringConnection#DEFAULT_CONNECTION_RECOVERY_TRIGGERING_CONDITION} recovers from. A channel the
     * broker closed on its own is never recovered at all. The other is a {@link RabbitMqSourceException} caused by an
     * {@link IOException}. A failed flush of the connection's socket throws one, and before the throw a recovering
     * connection starts a thread that closes it, then recovers after that close. A write that fails before the flush,
     * while the frame is copied into the socket's buffer, throws one without starting that thread. A
     * {@code TrafficListener} or {@code MetricsCollector} written in Kotlin throws one too, and so does NIO's
     * {@code Frame enqueuing failed} on a connection a memory alarm has blocked, both with the connection still up. A
     * connection without automatic recovery never comes back, so every failure on it is false here.
     * <p>
     * A close is judged by amqp-client's default recovery triggering condition, which recovers from every connection
     * close the application didn't start, and from a close after a missed heartbeat. A {@code ConnectionFactory} given
     * a condition of its own that differs from the default isn't followed, since the client doesn't expose the one a
     * connection was built with.
     */
    public boolean isLostToConnectionRecovery(Throwable failure) {
        if (!(consumeChannel instanceof Recoverable)) {
            return false;
        }
        if (failure instanceof ShutdownSignalException shutdown) {
            return isRecoveredFromByDefault(shutdown);
        }
        return failure instanceof RabbitMqSourceException && failure.getCause() instanceof IOException;
    }

    /**
     * Whether {@code close}, reported to a shutdown listener on the delivery's channel, ends that channel for good, so
     * the source on it stops. False for a close {@link #isLostToConnectionRecovery(Throwable)} accepts.
     * <p>
     * Every other close of a {@link Recoverable} channel is final. So is every close of the client's own
     * {@link AMQChannel}, which only a connection without automatic recovery hands out. On any other channel, a
     * wrapper around the client's own say, a close of the channel alone is final, and so is a connection close that
     * {@link AutorecoveringConnection#DEFAULT_CONNECTION_RECOVERY_TRIGGERING_CONDITION} doesn't recover from, since
     * the client underneath reopens neither. A connection close that the default condition recovers from isn't final
     * there, since a recovery underneath may reopen the channel.
     */
    public boolean isClosedForGood(ShutdownSignalException close) {
        if (isLostToConnectionRecovery(close)) {
            return false;
        }
        return !mayHideRecovery() || !isRecoveredFromByDefault(close);
    }

    /**
     * Whether the delivery's channel is neither {@link Recoverable} nor the client's own {@link AMQChannel}, as a
     * channel a wrapping {@code Connection} hands out can be, so a recovery underneath may reopen it without the
     * source being told.
     */
    public boolean mayHideRecovery() {
        return !(consumeChannel instanceof Recoverable) && !(consumeChannel instanceof AMQChannel);
    }

    private static boolean isRecoveredFromByDefault(ShutdownSignalException close) {
        return close.isHardError() && AutorecoveringConnection.DEFAULT_CONNECTION_RECOVERY_TRIGGERING_CONDITION.test(close);
    }

    /**
     * Negatively acknowledges {@code deliveryTag} with requeue, on the delivery's own channel, unconditionally,
     * bypassing {@link DeliveryFailurePolicy} entirely, and logging nothing itself.
     * <p>
     * Like {@link #ack(long)}, a call for a tag issued before a connection recovery returns normally and sends
     * nothing, and the broker delivers that message again.
     *
     * @deprecated For the same reason as {@link #apply(long, BasicProperties, byte[])}. Keep the delivery
     * unacknowledged and try it again instead.
     */
    @Deprecated
    public void redeliver(long deliveryTag) {
        try {
            consumeChannel.basicNack(deliveryTag, false, true);
        } catch (IOException e) {
            throw new RabbitMqSourceException("Failed to negatively acknowledge delivery tag " + deliveryTag, e);
        }
    }

    /**
     * {@link #redeliver(long)}, plus a single {@code warn} log line.
     *
     * @deprecated For the same reason as {@link #apply(long, BasicProperties, byte[])}. Keep the delivery
     * unacknowledged and try it again instead.
     */
    @Deprecated
    public void redeliverFailure(long deliveryTag) {
        redeliver(deliveryTag);
        log.warn("Sent a negative acknowledgement with requeue for delivery tag {} after it failed.", deliveryTag);
    }

    /**
     * Closes the parking publisher this action built, if {@link DeliveryFailurePolicy#PARK} was configured. Does
     * not touch {@code consumeChannel}, which the source that owns it closes itself. Best effort, a failure closing
     * it is logged rather than thrown, since it happens during teardown with nothing left to hand it to.
     */
    @Override
    public void close() {
        if (parkingPublisher != null) {
            try {
                parkingPublisher.close();
            } catch (IOException | ShutdownSignalException | TimeoutException e) {
                log.warn("Failed to close the parking publisher cleanly during shutdown.", e);
            }
        }
    }
}

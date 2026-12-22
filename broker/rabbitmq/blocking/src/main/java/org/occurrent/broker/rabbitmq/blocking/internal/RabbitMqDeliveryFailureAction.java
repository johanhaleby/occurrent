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

import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSink;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSource;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDestination;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqPublishException;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqPublishTimeoutException;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceException;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqUnroutableEventException;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.AMQChannel;
import com.rabbitmq.client.impl.AMQConnection;
import com.rabbitmq.client.impl.recovery.RecoveryAwareAMQConnection;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceListenerCalls;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqTeardown;
import org.occurrent.subscription.RoutingOutcome;
import org.slf4j.Logger;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

import static java.util.Objects.requireNonNull;

/**
 * What a broker source does with a delivery it will not acknowledge, per ADR 133 decision 7. Shared between
 * {@link RabbitMqCloudEventSource} and {@code RabbitMqDomainEventSource} rather than written twice, since both apply
 * exactly the same sequence: {@link DeliveryFailurePolicy#REDELIVER} negatively acknowledges the original with
 * requeue, and {@link DeliveryFailurePolicy#PARK} republishes the original to a parking destination through a
 * {@link RabbitMqConfirmPublisher}, waits for that publish's own confirm, and only then acknowledges the original.
 * Neither branch ever acknowledges the original directly on the failure path. That is the one thing this class
 * exists to make impossible to get wrong twice.
 * <p>
 * {@link #apply(long, BasicProperties, byte[], BooleanSupplier)} always parks or redelivers the delivery's own raw {@code properties}
 * and {@code body}, unchanged apart from {@link RabbitMqDestination#headers() parkingDestination}'s own configured
 * headers layered on top, whether or not the source managed to rebuild a CloudEvent from them. A parked message
 * therefore keeps every AMQP field outside the CloudEvents mapping, a caller-supplied {@code correlationId},
 * {@code appId} or {@code replyTo} among them, rather than only the attributes
 * {@link RabbitMqCloudEventMapper#toBasicProperties(io.cloudevents.CloudEvent, java.util.Map)} would have rebuilt
 * from a decoded event.
 * <p>
 * A failed parking publish (the parking exchange unavailable, its own confirm timing out, a {@code basic.return}
 * because nothing is bound to the parking routing key, ...) leaves the original unacknowledged, so it is not lost.
 * {@link #apply(long, BasicProperties, byte[], BooleanSupplier)} tells the source whether to hold it and park again.
 * The failure is logged, since an operator needs to see it. RabbitMQ's own dead-lettering is never used for this, per
 * ADR 133 decision 7: it can discard the message outright with no matching dead-letter exchange, and even with one it
 * republishes without publisher confirms.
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
    private final @Nullable Connection connection;
    private final RabbitMqConnectionRecovery connectionRecovery = new RabbitMqConnectionRecovery();
    private final DeliveryFailurePolicy policy;
    private final @Nullable RabbitMqConfirmPublisher parkingPublisher;
    private final @Nullable RabbitMqDestination parkingDestination;
    private final Logger log;
    private final RabbitMqSourceListenerCalls listener;

    /**
     * Calls no listener. See
     * {@link #RabbitMqDeliveryFailureAction(Channel, DeliveryFailurePolicy, RabbitMqConfirmPublisher, RabbitMqDestination, Logger, RabbitMqSourceListenerCalls)}.
     *
     * @param consumeChannel   The channel the failing delivery arrived on. Acknowledgement and negative
     *                         acknowledgement must happen on this exact channel.
     * @param policy           What to do with a delivery that failed or was refused.
     * @param parkingPublisher Publishes to the parking destination. Required when {@code policy} is
     *                         {@link DeliveryFailurePolicy#PARK}, otherwise ignored.
     * @param parkingDestination The exchange and routing key {@code parkingPublisher} publishes to. Required
     *                         together with {@code parkingPublisher} when {@code policy} is {@code PARK}.
     */
    public RabbitMqDeliveryFailureAction(Channel consumeChannel, DeliveryFailurePolicy policy, @Nullable RabbitMqConfirmPublisher parkingPublisher,
                                          @Nullable RabbitMqDestination parkingDestination, Logger log) {
        this(consumeChannel, policy, parkingPublisher, parkingDestination, log, RabbitMqSourceListenerCalls.none());
    }

    /**
     * @param consumeChannel   The channel the failing delivery arrived on. Acknowledgement and negative
     *                         acknowledgement must happen on this exact channel.
     * @param policy           What to do with a delivery that failed or was refused.
     * @param parkingPublisher Publishes to the parking destination. Required when {@code policy} is
     *                         {@link DeliveryFailurePolicy#PARK}, otherwise ignored.
     * @param parkingDestination The exchange and routing key {@code parkingPublisher} publishes to. Required
     *                         together with {@code parkingPublisher} when {@code policy} is {@code PARK}.
     * @param listener         Told when a delivery is parked or redelivered.
     */
    public RabbitMqDeliveryFailureAction(Channel consumeChannel, DeliveryFailurePolicy policy, @Nullable RabbitMqConfirmPublisher parkingPublisher,
                                          @Nullable RabbitMqDestination parkingDestination, Logger log, RabbitMqSourceListenerCalls listener) {
        this(consumeChannel, policy, parkingPublisher, parkingDestination, log, listener, null);
    }

    private RabbitMqDeliveryFailureAction(Channel consumeChannel, DeliveryFailurePolicy policy, @Nullable RabbitMqConfirmPublisher parkingPublisher,
                                          @Nullable RabbitMqDestination parkingDestination, Logger log, RabbitMqSourceListenerCalls listener,
                                          @Nullable Connection connection) {
        this.connection = connection;
        this.listener = requireNonNull(listener, "listener cannot be null");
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
        return create(connection, consumeChannel, policy, parkingDestination, log, RabbitMqSourceListenerCalls.none());
    }

    /**
     * Internal factory for the CloudEvent and domain event sources. It shares their listener for parking and
     * returning deliveries.
     */
    public static RabbitMqDeliveryFailureAction create(Connection connection, Channel consumeChannel, DeliveryFailurePolicy policy,
                                                         @Nullable RabbitMqDestination parkingDestination, Logger log,
                                                         RabbitMqSourceListenerCalls listener) {
        if (policy == DeliveryFailurePolicy.PARK && parkingDestination == null) {
            throw new IllegalStateException("A parkingDestination is required when onDeliveryFailure(PARK) is set");
        }
        if (policy != DeliveryFailurePolicy.PARK) {
            return new RabbitMqDeliveryFailureAction(consumeChannel, policy, null, null, log, listener, connection);
        }
        RabbitMqConfirmPublisher parkingPublisher = new RabbitMqConfirmPublisher(connection, PARK_ACKNOWLEDGEMENT_TIMEOUT);
        try {
            return new RabbitMqDeliveryFailureAction(consumeChannel, policy, parkingPublisher, parkingDestination, log, listener, connection);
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
     * Applies this failure action to the delivery {@code deliveryTag} identifies, republishing its own raw
     * {@code properties} and {@code body}, plus the parking destination's own configured headers, when
     * {@link DeliveryFailurePolicy#PARK} is configured, whether or not the source managed to rebuild a CloudEvent
     * from them. {@link DeliveryFailurePolicy#PARK} acknowledges {@code deliveryTag} only once that publish has
     * been confirmed and not returned as unroutable, and then tells the listener it was parked if
     * {@code acknowledgementSent} says the client sent that acknowledgement on the channel that delivered it rather
     * than dropping it for a channel a recovery replaced. Never acknowledges
     * {@code deliveryTag} directly. A park that fails leaves the delivery unacknowledged for the source to hold.
     * {@link DeliveryFailurePolicy#REDELIVER} puts the delivery back on the queue.
     *
     * @return {@link RabbitMqHeldWindow.Outcome#TERMINAL} when the delivery was parked and acknowledged, or put back on
     * the queue. {@link RabbitMqHeldWindow.Outcome#FAILED} when the park is to be tried again, because no copy was
     * parked or RabbitMQ refused the copy with a negative acknowledgement (nack). After a nack, queues with room can
     * still have got a copy.
     * {@link RabbitMqHeldWindow.Outcome#UNCERTAIN} when the publish may or may not have reached the broker.
     */
    public RabbitMqHeldWindow.Outcome apply(long deliveryTag, BasicProperties properties, byte[] body,
                                            BooleanSupplier acknowledgementSent) {
        requireNonNull(properties, "properties cannot be null");
        requireNonNull(body, "body cannot be null");
        requireNonNull(acknowledgementSent, "acknowledgementSent cannot be null");
        if (policy == DeliveryFailurePolicy.REDELIVER) {
            redeliverFailure(deliveryTag);
            return RabbitMqHeldWindow.Outcome.TERMINAL;
        }
        return park(deliveryTag, properties, body, acknowledgementSent);
    }

    private RabbitMqHeldWindow.Outcome park(long deliveryTag, BasicProperties properties, byte[] body,
                                            BooleanSupplier acknowledgementSent) {
        RabbitMqDestination destination = requireNonNull(parkingDestination);
        BasicProperties parkedProperties = withDestinationHeaders(properties, destination);
        try {
            requireNonNull(parkingPublisher).publish(destination.exchange(), destination.routingKey(), parkedProperties, body);
        } catch (RuntimeException e) {
            if (e instanceof RabbitMqConfirmPublisher.NackedException) {
                log.warn("Failed to park delivery tag {}. RabbitMQ refused the copy, and queues with room can still have got one. " +
                        "The original was not acknowledged here.", deliveryTag, e);
                return RabbitMqHeldWindow.Outcome.FAILED;
            }
            if (noCopyParked(e)) {
                log.warn("Failed to park delivery tag {}, and no copy was parked. The original was not acknowledged here.",
                        deliveryTag, e);
                return RabbitMqHeldWindow.Outcome.FAILED;
            }
            log.error("Parking delivery tag {} failed after the copy may have reached the broker, so it may or may not " +
                    "be parked.", deliveryTag, e);
            return RabbitMqHeldWindow.Outcome.UNCERTAIN;
        }
        ack(deliveryTag);
        log.warn("Parked a copy of delivery tag {} to exchange \"{}\" routing key \"{}\" and handed the acknowledgement " +
                "for the original to the client, which drops it if a connection recovery replaced the delivery's channel.",
                deliveryTag, destination.exchange(), destination.routingKey());
        if (acknowledgementSent.getAsBoolean()) {
            listener.parked();
        }
        return RabbitMqHeldWindow.Outcome.TERMINAL;
    }

    // A park whose copy the broker returned as unroutable, or that failed before anything was sent because the publisher
    // was closed or the message didn't encode, which the publisher rethrows unwrapped. A nack, a timeout, a shutdown, an
    // interrupt or an IOException may come after a queue got the copy.
    static boolean noCopyParked(RuntimeException failure) {
        if (failure instanceof RabbitMqConfirmPublisher.NackedException) {
            return false;
        }
        if (failure instanceof RabbitMqUnroutableEventException) {
            return true;
        }
        if (failure instanceof RabbitMqPublishException) {
            return !(failure instanceof RabbitMqPublishTimeoutException) && failure.getCause() == null;
        }
        return !(failure instanceof ShutdownSignalException);
    }

    /**
     * The {@link DeliveryFailurePolicy} this action applies. Exposed so a source can pace a
     * {@link DeliveryFailurePolicy#REDELIVER} failure itself, held and released once per poll the same way it
     * already paces {@link RoutingOutcome#DEFERRED}, rather than nacking it immediately on every attempt, without
     * duplicating the policy this action was already built with.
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
     * Acknowledges {@code deliveryTag} on the delivery's own channel. Used for a delivery that succeeded, and
     * internally once a park publish has been confirmed.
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
     * Whether RabbitMQ can reopen the channel and redeliver the unsettled delivery.
     * An I/O failure on a recovering channel may precede the connection shutdown signal.
     */
    public boolean isLostToConnectionRecovery(Throwable failure) {
        if (failure instanceof ShutdownSignalException close) {
            return close.isHardError() && (close.getReference() instanceof RecoveryAwareAMQConnection
                    || consumeChannel instanceof Recoverable && mayRecoverWithoutClientCallback(close));
        }
        return consumeChannel instanceof Recoverable
                && failure instanceof RabbitMqSourceException && failure.getCause() instanceof IOException;
    }

    public boolean isClosedForGood(ShutdownSignalException close) {
        return !isLostToConnectionRecovery(close) && (!mayHideRecovery() || !mayRecoverWithoutClientCallback(close));
    }

    /**
     * Whether a channel decorator may hide the client's recovery callbacks.
     */
    public boolean mayHideRecovery() {
        return !(consumeChannel instanceof Recoverable) && !(consumeChannel instanceof AMQChannel);
    }

    // Some channel implementations supply no RabbitMQ connection reference in the shutdown signal.
    private static boolean mayRecoverWithoutClientCallback(ShutdownSignalException close) {
        return close.isHardError() && !(close.getReference() instanceof AMQConnection)
                && AutorecoveringConnection.DEFAULT_CONNECTION_RECOVERY_TRIGGERING_CONDITION.test(close);
    }

    public void watchConnectionShutdowns() {
        if (connection != null) {
            connectionRecovery.watch(connection);
        }
    }

    public void stopWatchingConnectionShutdowns() {
        if (connection != null) {
            connection.removeShutdownListener(connectionRecovery);
        }
    }

    public void observeChannelShutdown(ShutdownSignalException close) {
        connectionRecovery.observeChannelShutdown(close);
    }

    public boolean awaitingNioShutdown() {
        ShutdownSignalException close = consumeChannel.getCloseReason();
        return close != null && connectionRecovery.awaitingNioShutdown(close) && consumeChannel.getCloseReason() == close;
    }

    public @Nullable ShutdownSignalException closeAfterRecoveryEnded() {
        ShutdownSignalException close = consumeChannel.getCloseReason();
        // The channel may have switched delegates between the first read and the client's callback.
        if (close != null && connectionRecovery.finished(close) && consumeChannel.getCloseReason() == close) {
            return close;
        }
        return null;
    }

    /**
     * Negatively acknowledges {@code deliveryTag} with requeue, on the delivery's own channel, unconditionally,
     * bypassing {@link DeliveryFailurePolicy} entirely, and logging nothing itself. Public, unlike
     * {@link #apply(long, BasicProperties, byte[], BooleanSupplier)}, for {@link RoutingOutcome#DEFERRED} and
     * {@link RoutingOutcome#UNAVAILABLE}. A message a catch-up-then-live engine cannot accept yet, or a
     * subscription paused or not running, is never a candidate for {@link DeliveryFailurePolicy#PARK}, whatever
     * this source is configured with, since nothing here is broken or wrong, only not ready yet, and pacing a
     * source's own consumer this way happens far too often, by design, for a log line per occurrence to be useful.
     * See {@link #redeliverFailure(long)} for the equivalent used on an actual failure, which does log.
     * <p>
     * Like {@link #ack(long)}, a call for a tag issued before a connection recovery returns normally and sends
     * nothing, and the broker delivers that message again.
     */
    public void redeliver(long deliveryTag) {
        try {
            consumeChannel.basicNack(deliveryTag, false, true);
        } catch (IOException e) {
            throw new RabbitMqSourceException("Failed to negatively acknowledge delivery tag " + deliveryTag, e);
        }
    }

    /**
     * {@link #redeliver(long)}, plus a single {@code warn} log line, for a genuine {@link DeliveryFailurePolicy#REDELIVER}
     * failure rather than pacing: a handler or filter that failed, say. The one line an operator needs for that
     * event. A caller reaching this must not also log the same failure itself, the same way a caller of
     * {@link #apply(long, BasicProperties, byte[], BooleanSupplier)}'s {@code PARK} branch already relies on {@link #park} alone to
     * log it. Tells the listener the delivery was redelivered once the negative acknowledgement was handed to the
     * client, and not when it throws.
     */
    public void redeliverFailure(long deliveryTag) {
        redeliver(deliveryTag);
        log.warn("Handed a negative acknowledgement with requeue for delivery tag {} to the client after it failed. " +
                "The client drops it if a connection recovery replaced the delivery's channel.", deliveryTag);
        listener.redelivered();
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

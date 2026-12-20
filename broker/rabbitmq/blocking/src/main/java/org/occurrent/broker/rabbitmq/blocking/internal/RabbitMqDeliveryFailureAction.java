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
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceListenerCalls;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqTeardown;
import org.occurrent.subscription.RoutingOutcome;
import org.slf4j.Logger;

import java.io.IOException;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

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
 * because nothing is bound to the parking routing key, ...) negatively acknowledges the original with requeue
 * instead, the same as {@code REDELIVER}, so the original is redelivered rather than lost. Logged at {@code warn}
 * either way, since a park that silently falls back to redelivery is a configuration problem an operator needs to
 * see, and RabbitMQ's own dead-lettering is never used for this, per ADR 133 decision 7: it can discard the message
 * outright with no matching dead-letter exchange, and even with one it republishes without publisher confirms.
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

    // The client sets it before it closes or aborts an AutorecoveringConnection, and keeps it private. Null when it
    // can't be read.
    private static final @Nullable Field MANUALLY_CLOSED = manuallyClosedField();

    private final Channel consumeChannel;
    private final @Nullable Connection connection;
    private final DeliveryFailurePolicy policy;
    private final @Nullable RabbitMqConfirmPublisher parkingPublisher;
    private final @Nullable RabbitMqDestination parkingDestination;
    private final Logger log;
    private final RabbitMqSourceListenerCalls listener;
    private final Predicate<ShutdownSignalException> recoveryCondition;
    private final Object classificationLock = new Object();
    // Guarded by classificationLock
    private @Nullable Classified classified;

    /**
     * Calls no listener. See
     * {@link #RabbitMqDeliveryFailureAction(Channel, DeliveryFailurePolicy, RabbitMqConfirmPublisher, RabbitMqDestination, Logger, RabbitMqSourceListenerCalls)}.
     *
     * @param consumeChannel   The channel the failing delivery arrived on. Acknowledgement and negative
     *                         acknowledgement must happen on this exact channel.
     * @param policy           What to do with a delivery nothing consumed.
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
     * @param policy           What to do with a delivery nothing consumed.
     * @param parkingPublisher Publishes to the parking destination. Required when {@code policy} is
     *                         {@link DeliveryFailurePolicy#PARK}, otherwise ignored.
     * @param parkingDestination The exchange and routing key {@code parkingPublisher} publishes to. Required
     *                         together with {@code parkingPublisher} when {@code policy} is {@code PARK}.
     * @param listener         Told when a delivery is parked or redelivered.
     */
    public RabbitMqDeliveryFailureAction(Channel consumeChannel, DeliveryFailurePolicy policy, @Nullable RabbitMqConfirmPublisher parkingPublisher,
                                          @Nullable RabbitMqDestination parkingDestination, Logger log, RabbitMqSourceListenerCalls listener) {
        this(consumeChannel, policy, parkingPublisher, parkingDestination, log, listener, AutorecoveringConnection.DEFAULT_CONNECTION_RECOVERY_TRIGGERING_CONDITION);
    }

    /**
     * @param recoveryCondition Tells whether the client recovers the connection from a close. The condition the
     *                          {@code ConnectionFactory} was given with {@code setConnectionRecoveryTriggeringCondition},
     *                          or amqp-client's default one when it was given none.
     * @see #RabbitMqDeliveryFailureAction(Channel, DeliveryFailurePolicy, RabbitMqConfirmPublisher, RabbitMqDestination, Logger, RabbitMqSourceListenerCalls)
     */
    public RabbitMqDeliveryFailureAction(Channel consumeChannel, DeliveryFailurePolicy policy, @Nullable RabbitMqConfirmPublisher parkingPublisher,
                                          @Nullable RabbitMqDestination parkingDestination, Logger log, RabbitMqSourceListenerCalls listener,
                                          Predicate<ShutdownSignalException> recoveryCondition) {
        this(consumeChannel, policy, parkingPublisher, parkingDestination, log, listener, recoveryCondition, null);
    }

    /**
     * @param connection The connection {@code consumeChannel} was opened on, the one the application closes and
     *                   aborts. Read for whether the application closed it. A channel the client's own
     *                   {@code AutorecoveringConnection} opened returns the connection underneath it from
     *                   {@code getConnection()}, so it can't stand in for this. The channel's own connection is read
     *                   when this is {@code null}.
     * @see #RabbitMqDeliveryFailureAction(Channel, DeliveryFailurePolicy, RabbitMqConfirmPublisher, RabbitMqDestination, Logger, RabbitMqSourceListenerCalls, Predicate)
     */
    public RabbitMqDeliveryFailureAction(Channel consumeChannel, DeliveryFailurePolicy policy, @Nullable RabbitMqConfirmPublisher parkingPublisher,
                                          @Nullable RabbitMqDestination parkingDestination, Logger log, RabbitMqSourceListenerCalls listener,
                                          Predicate<ShutdownSignalException> recoveryCondition, @Nullable Connection connection) {
        this.connection = connection;
        this.recoveryCondition = requireNonNull(recoveryCondition, "recoveryCondition cannot be null");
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
        return create(connection, consumeChannel, policy, parkingDestination, log, listener, AutorecoveringConnection.DEFAULT_CONNECTION_RECOVERY_TRIGGERING_CONDITION);
    }

    /**
     * Internal factory for the CloudEvent and domain event sources. It also takes the condition a close is tested
     * against, see {@link #isLostToConnectionRecovery(Throwable)}.
     */
    public static RabbitMqDeliveryFailureAction create(Connection connection, Channel consumeChannel, DeliveryFailurePolicy policy,
                                                         @Nullable RabbitMqDestination parkingDestination, Logger log,
                                                         RabbitMqSourceListenerCalls listener, Predicate<ShutdownSignalException> recoveryCondition) {
        if (policy == DeliveryFailurePolicy.PARK && parkingDestination == null) {
            throw new IllegalStateException("A parkingDestination is required when onDeliveryFailure(PARK) is set");
        }
        if (policy != DeliveryFailurePolicy.PARK) {
            return new RabbitMqDeliveryFailureAction(consumeChannel, policy, null, null, log, listener, recoveryCondition, connection);
        }
        RabbitMqConfirmPublisher parkingPublisher = new RabbitMqConfirmPublisher(connection, PARK_ACKNOWLEDGEMENT_TIMEOUT);
        try {
            return new RabbitMqDeliveryFailureAction(consumeChannel, policy, parkingPublisher, parkingDestination, log, listener, recoveryCondition, connection);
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
     * the queue. {@link RabbitMqHeldWindow.Outcome#FAILED} when the broker refused the park, so no copy was parked.
     * {@link RabbitMqHeldWindow.Outcome#UNCERTAIN} when a copy may or may not have been parked.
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
            if (noCopyParked(e)) {
                log.warn("Failed to park delivery tag {}, and no copy was parked. Holding it unacknowledged to try " +
                        "again on the next poll.", deliveryTag, e);
                return RabbitMqHeldWindow.Outcome.FAILED;
            }
            log.error("Parking delivery tag {} failed after the copy may have reached the broker, so it may or may not " +
                    "be parked.", deliveryTag, e);
            return RabbitMqHeldWindow.Outcome.UNCERTAIN;
        }
        ack(deliveryTag);
        log.warn("Parked a copy of delivery tag {} to exchange \"{}\" routing key \"{}\" and sent the acknowledgement " +
                "for the original.", deliveryTag, destination.exchange(), destination.routingKey());
        if (acknowledgementSent.getAsBoolean()) {
            listener.parked();
        }
        return RabbitMqHeldWindow.Outcome.TERMINAL;
    }

    // A park whose copy the broker returned as unroutable or refused with a nack, or that failed before anything was
    // sent: the publisher was closed, or the message didn't encode, which the publisher rethrows unwrapped. A timeout,
    // a shutdown, an interrupt or an IOException may come after the copy was written.
    static boolean noCopyParked(RuntimeException failure) {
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
     * Whether {@code failure}, thrown by {@link #ack(long)}, {@link #redeliver(long)} or
     * {@link #apply(long, BasicProperties, byte[], BooleanSupplier)}, or reported to a shutdown listener on the delivery's channel, can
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
     * the recovery condition accepts. A channel the broker closed on its own is never recovered at all. The other is a {@link RabbitMqSourceException} caused by an
     * {@link IOException}. A failed flush of the connection's socket throws one, and before the throw a recovering
     * connection starts a thread that closes it, then recovers after that close. A write that fails before the flush,
     * while the frame is copied into the socket's buffer, throws one without starting that thread. A
     * {@code TrafficListener} or {@code MetricsCollector} written in Kotlin throws one too, and so does NIO's
     * {@code Frame enqueuing failed} on a connection a memory alarm has blocked, both with the connection still up. A
     * connection without automatic recovery never comes back, so every failure on it is false here.
     * <p>
     * A close is judged by the recovery condition this action was given, which should be the one the
     * {@code ConnectionFactory} was given with {@code setConnectionRecoveryTriggeringCondition}, since the client
     * doesn't expose it. Without one it is amqp-client's default recovery triggering condition, which recovers from
     * every connection close the application didn't start, and from a close after a missed heartbeat. A close or an
     * abort called on the {@code AutorecoveringConnection} is never accepted, whatever the condition says, since the
     * client doesn't recover from it. The source tells one from the connection's own manual-close flag, which the
     * client sets before it closes or aborts, and not from {@link ShutdownSignalException#isInitiatedByApplication()},
     * which a close of the connection underneath carries too, as one from an exception handler does. The condition
     * decides that close like any other, and the client recovers when it accepts. When the flag can't be read, for a
     * connection that isn't the client's own {@code AutorecoveringConnection}, every close with that mark counts as
     * one the application called. The condition is asked exactly once per close, whichever thread sees it first,
     * about the close itself rather than the {@code AlreadyClosedException} an acknowledgement on the closed channel
     * throws, and every other failure from the same close, on any thread, gets that answer. A condition that throws
     * gives the answer that the client doesn't recover from the close.
     */
    public boolean isLostToConnectionRecovery(Throwable failure) {
        if (!(consumeChannel instanceof Recoverable)) {
            return false;
        }
        if (failure instanceof ShutdownSignalException shutdown) {
            return isRecoveredFrom(shutdown);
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
     * the recovery condition doesn't accept, since the client underneath reopens neither. A connection close that the
     * recovery condition accepts isn't final
     * there, since a recovery underneath may reopen the channel.
     */
    public boolean isClosedForGood(ShutdownSignalException close) {
        if (isLostToConnectionRecovery(close)) {
            return false;
        }
        return !mayHideRecovery() || !isRecoveredFrom(close);
    }

    /**
     * Whether the delivery's channel is neither {@link Recoverable} nor the client's own {@link AMQChannel}, as a
     * channel a wrapping {@code Connection} hands out can be, so a recovery underneath may reopen it without the
     * source being told.
     */
    public boolean mayHideRecovery() {
        return !(consumeChannel instanceof Recoverable) && !(consumeChannel instanceof AMQChannel);
    }

    // Asks the recovery condition once per close, so the shutdown listener and an acknowledgement that failed on the
    // same close always get the same answer. A connection or channel closes once, so the object a close refers to tells
    // two signals of one close apart from those of the next. The client rejects an acknowledgement on a closed channel
    // with an AlreadyClosedException copied from the close, and the condition is asked about that close rather than the
    // copy whenever the channel still has it.
    // The lookup and the condition call are one step under the lock, so a second thread that sees the same close waits
    // for the first one's answer and reuses it rather than asking again. Nothing here calls back into this action, and
    // the lock is held only while the condition runs once per close.
    private boolean isRecoveredFrom(ShutdownSignalException close) {
        ShutdownSignalException original = originalOf(close);
        synchronized (classificationLock) {
            Classified last = classified;
            if (last != null && isSameClose(last.close(), original)) {
                return last.recovered();
            }
            boolean recovered = isRecoverable(original);
            classified = new Classified(original, recovered);
            return recovered;
        }
    }

    private boolean isRecoverable(ShutdownSignalException close) {
        if (!close.isHardError() || isApplicationClose(close)) {
            return false;
        }
        try {
            return recoveryCondition.test(close);
        } catch (RuntimeException e) {
            log.warn("The recovery condition threw for a close of the connection under the channel. Treating the close as one "
                    + "the client doesn't recover from, and not asking again for it.", e);
            return false;
        }
    }

    // AutorecoveringConnection never recovers from its own close or abort, whatever its recovery triggering condition
    // says. A close of the connection underneath it, which an exception handler can call, carries the same
    // initiated-by-application mark but leaves the manual-close flag unset, and the condition decides it. A flag that
    // can't be read leaves the mark to decide.
    private boolean isApplicationClose(ShutdownSignalException close) {
        if (!close.isInitiatedByApplication()) {
            return false;
        }
        Boolean manuallyClosed = manuallyClosed(connection != null ? connection : consumeChannel.getConnection());
        return manuallyClosed == null || manuallyClosed;
    }

    private static @Nullable Boolean manuallyClosed(@Nullable Connection connection) {
        if (MANUALLY_CLOSED == null || !(connection instanceof AutorecoveringConnection)) {
            return null;
        }
        try {
            return MANUALLY_CLOSED.getBoolean(connection);
        } catch (IllegalAccessException | RuntimeException e) {
            return null;
        }
    }

    private static @Nullable Field manuallyClosedField() {
        try {
            Field field = AutorecoveringConnection.class.getDeclaredField("manuallyClosed");
            field.setAccessible(true);
            return field;
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }

    private ShutdownSignalException originalOf(ShutdownSignalException close) {
        if (!(close instanceof AlreadyClosedException)) {
            return close;
        }
        ShutdownSignalException closeReason = consumeChannel.getCloseReason();
        return closeReason != null && isSameClose(closeReason, close) ? closeReason : close;
    }

    private static boolean isSameClose(ShutdownSignalException a, ShutdownSignalException b) {
        return a == b || a.isHardError() == b.isHardError() && a.getReference() != null && a.getReference() == b.getReference();
    }

    private record Classified(ShutdownSignalException close, boolean recovered) {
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
        log.warn("Sent a negative acknowledgement with requeue for delivery tag {} after it failed.", deliveryTag);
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

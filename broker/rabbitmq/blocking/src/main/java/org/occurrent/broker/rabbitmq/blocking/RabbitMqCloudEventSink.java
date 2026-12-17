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

import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConfirmPublisher;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ShutdownSignalException;
import io.cloudevents.CloudEvent;
import org.occurrent.broker.api.blocking.CloudEventForwarder;
import org.occurrent.broker.api.blocking.CloudEventSink;
import org.occurrent.broker.api.blocking.DestinationResolver;
import org.occurrent.retry.RetryStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.TimeoutException;

import static java.util.Objects.requireNonNull;

/**
 * Publishes a {@link CloudEvent} to RabbitMQ, by default in the CloudEvents binary content mode
 * {@link RabbitMqCloudEventMapper} defines, or in the format a {@link RabbitMqOutboundMapper} set on the builder
 * writes. Bring-your-own-sink is the primary way to use the broker modules at all, so use this one when you have
 * not already written your own {@link CloudEventSink}. It is a complete, confirmed, at-least-once publisher rather
 * than a starting point to copy from.
 * <p>
 * {@link #publish(CloudEvent)} does not return until the broker has confirmed the message and, by default, routed it.
 * Publisher confirms are required, enabled once when {@link #builder(Connection, DestinationResolver)} builds the
 * sink's own {@link Channel}, and a confirm alone is not enough, since RabbitMQ confirms a publish to an exchange
 * with no matching binding and then discards it. Every publish also sets {@code mandatory}, and by default a
 * {@code basic.return} for it fails the publish with {@link RabbitMqUnroutableEventException} even though the
 * confirm that follows it would otherwise look like success. {@link Builder#onUnroutable(RabbitMqUnroutablePolicy)}
 * can make the sink log a warning for a returned message and continue instead. An acknowledgement timeout, five
 * seconds by default, bounds the wait and fails it with {@link RabbitMqPublishTimeoutException} rather than
 * blocking forever on a broker that never answers, and {@link Builder#acknowledgementTimeout(Duration)} is not
 * offered as something that can be turned off, for the same reason {@link CloudEventSink}'s own javadoc gives. A
 * publish that ends this way, one abandoned to an interrupted wait, or one whose channel shuts down mid-publish, is
 * left outstanding on the
 * broker's side of that channel (or the channel itself is simply gone), so this sink retires the channel and opens
 * a fresh one underneath it, and a later publish is never kept waiting on an abandoned one, blamed for its eventual
 * nack, or stuck permanently on a channel the broker already closed. A message the client fails to encode retires
 * the channel too, since the client counts the publish as waiting for a confirm before it encodes the message. That
 * recovery reaches a channel-level
 * shutdown. After a connection-level one there is no connection to reopen a channel on until the caller's own
 * {@link Connection} reconnects, which RabbitMQ's client offers as automatic connection recovery. A publish made
 * during that outage fails. Every publish checks that its channel is open before using it and opens a new one when it
 * is not, so the first publish after the reconnect works without another failed publish to repair the channel first.
 * <p>
 * Each publish carries its own random token in an internal header, so a {@code basic.return} is matched to the
 * publish it belongs to and never to a different one, including a retry of the same event after an earlier attempt's
 * acknowledgement timed out. A {@code correlationId} the caller sets passes through unchanged. Publishes on one sink
 * are still serialized on its channel, the simplest way to avoid depending on exactly how this client version
 * handles concurrent publishing on one {@link Channel}. An application that needs more publish throughput than one
 * serialized channel gives builds more than one sink, each with its own {@link Channel}.
 * <p>
 * A transient failure is retried under {@link Builder#retryStrategy(RetryStrategy)} before a caller sees it,
 * exponential backoff from 100 ms up to 2 seconds by default and no cap on the number of attempts. That includes an
 * {@link IOException} from encoding a header that a custom {@link RabbitMqOutboundMapper} set, which can fail the same
 * way on every attempt, so give such a sink a retry strategy with a cap on attempts. The retry is not
 * a substitute for the acknowledgement wait, since a publish that was never acknowledged is not known to have
 * failed, only to have an unknown outcome. Per ADR 133, an expired {@link RabbitMqPublishTimeoutException} is for
 * the caller to decide on rather than something this retry absorbs, so the default excludes it, along with
 * {@link RabbitMqUnroutableEventException}, a channel this client has already closed, an interrupted wait, and an
 * unrecognised cloud event type from the resolver, none of which a retry can turn into success. What stops an
 * uncapped retry from outliving its caller is {@link #close()}, not a limit on attempts. Once called, the attempt
 * already in flight is the last one, and {@link #publish(CloudEvent)} returns by throwing rather than retrying again.
 * <p>
 * Call {@link #close()} once the sink is no longer needed. It closes the {@link Channel} this sink created, not the
 * {@link Connection} it was given, since the connection may be shared with other channels the caller still owns.
 */
public final class RabbitMqCloudEventSink implements CloudEventSink, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RabbitMqCloudEventSink.class);

    private final DestinationResolver<RabbitMqDestination> resolver;
    private final RetryStrategy retryStrategy;
    private final RabbitMqConfirmPublisher publisher;
    private final RabbitMqUnroutablePolicy unroutablePolicy;
    private final RabbitMqOutboundMapper outboundMapper;
    private final RabbitMqSinkListener listener;
    private volatile boolean shutdown;

    private RabbitMqCloudEventSink(DestinationResolver<RabbitMqDestination> resolver, RetryStrategy retryStrategy, RabbitMqConfirmPublisher publisher,
                                   RabbitMqUnroutablePolicy unroutablePolicy, RabbitMqOutboundMapper outboundMapper, RabbitMqSinkListener listener) {
        this.outboundMapper = outboundMapper;
        this.listener = listener;
        this.resolver = resolver;
        this.retryStrategy = retryStrategy;
        this.publisher = publisher;
        this.unroutablePolicy = unroutablePolicy;
    }

    /**
     * @param connection The connection this sink creates its own confirm-mode {@link Channel} on. Not closed by
     *                    {@link #close()}, since other channels on it may still be in use.
     * @param resolver    Derives where each published event goes.
     */
    public static Builder builder(Connection connection, DestinationResolver<RabbitMqDestination> resolver) {
        return new Builder(connection, resolver);
    }

    @Override
    public void publish(CloudEvent cloudEvent) {
        requireNonNull(cloudEvent, "cloudEvent cannot be null");
        // The attempt count stays uncapped by design, the same choice NativeMongoCheckpointStorage makes, so the
        // shutdown predicate is what stops a retry started before close() from outliving this sink.
        retryStrategy.execute(() -> publishOnce(cloudEvent), __ -> !shutdown);
    }

    private void publishOnce(CloudEvent cloudEvent) {
        long startNanos = System.nanoTime();
        RabbitMqDestination destination;
        try {
            destination = resolvedDestination(cloudEvent);
        } catch (Throwable e) {
            // Throwable, since a resolver written in Kotlin can throw a checked exception. Rethrown unchanged
            report("unresolved", () -> listener.unresolved(e));
            throw e;
        }
        try {
            publishTo(destination, cloudEvent);
        } catch (RabbitMqUnroutableEventException e) {
            report("unroutable", () -> listener.unroutable(destination));
            // Caught inside the attempt rather than around the retry, so a RetryStrategy that retries everything
            // never publishes an event again that this policy has already accepted as dropped
            if (unroutablePolicy == RabbitMqUnroutablePolicy.FAIL) {
                throw e;
            }
            log.warn("The broker returned the event with id \"{}\" and type \"{}\" published to exchange \"{}\" with routing key \"{}\" "
                            + "because no queue matched it. The sink continues with the next event since its unroutable policy is {}.",
                    cloudEvent.getId(), cloudEvent.getType(), destination.exchange(), destination.routingKey(), unroutablePolicy);
            return;
        } catch (Throwable e) {
            // Throwable, since a mapper written in Kotlin can throw a checked exception. Rethrown unchanged
            report("failed", () -> listener.failed(destination, e));
            throw e;
        }
        Duration publishTime = Duration.ofNanos(System.nanoTime() - startNanos);
        report("published", () -> listener.published(destination, publishTime));
    }

    // A null from a resolver written in Kotlin or Java without null checks fails here, so failed(..) never gets one
    private RabbitMqDestination resolvedDestination(CloudEvent cloudEvent) {
        RabbitMqDestination destination = resolver.destinationFor(cloudEvent);
        if (destination == null) {
            throw new IllegalStateException("The " + DestinationResolver.class.getSimpleName() + " returned null for the event with id \""
                    + cloudEvent.getId() + "\" and type \"" + cloudEvent.getType() + "\"");
        }
        return destination;
    }

    private void publishTo(RabbitMqDestination destination, CloudEvent cloudEvent) {
        RabbitMqMessage message = outboundMapper.toMessage(cloudEvent, destination);
        if (message == null) {
            throw new IllegalStateException("The " + RabbitMqOutboundMapper.class.getSimpleName() + " returned null for the event with id \""
                    + cloudEvent.getId() + "\" and type \"" + cloudEvent.getType() + "\"");
        }
        BasicProperties properties = message.properties();
        if (properties.getDeliveryMode() == null) {
            properties = properties.builder().deliveryMode(2).build();
        }
        publisher.publish(destination.exchange(), destination.routingKey(), properties, message.body());
    }

    // Throwable, since a listener written in Kotlin can throw a checked exception through the Java interface, and a
    // listener that cannot link against its metrics library throws a LinkageError, neither of which may fail a publish.
    // A VirtualMachineError is rethrown, since nothing keeps running after one
    private void report(String callback, Runnable call) {
        try {
            call.run();
        } catch (VirtualMachineError e) {
            throw e;
        } catch (Throwable e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            log.warn("The {} listener threw from {}(..). Ignoring it.", listener.getClass().getName(), callback, e);
        }
    }

    /**
     * {@code false} once {@link #close()} has been called or the {@link Connection} this sink was built from is
     * closed, also while an automatic connection recovery is under way. {@code true} does not mean the next publish
     * works, since a publish to an exchange that does not exist fails while this stays {@code true}. Opens no
     * channel, so a channel this sink retired after a failed publish is not checked, since the next publish opens a
     * new one.
     */
    public boolean isOpen() {
        return !shutdown && publisher.isConnectionOpen();
    }

    /**
     * Closes the {@link Channel} this sink created. Does not close the {@link Connection} it was built from. Also
     * stops a {@link #publish(CloudEvent)} call that is still retrying a persistent-but-retriable failure on another
     * thread, rather than leaving it to retry indefinitely behind a shutdown that is waiting for it. The shutdown
     * flag this sets is polled during a retry's backoff sleep, not only read the next time a failed attempt decides
     * whether to retry, so a {@link #close()} landing mid-sleep is caught at the next poll rather than waiting out
     * the rest of the backoff. See {@code RetryExecution}'s shutdown-predicate handling for the poll cadence. A
     * publish after this fails with {@link RabbitMqPublishException}. Returns normally when the client reports that the
     * channel, or the connection under it, has shut down, whether that was before this call or while it waited for
     * the broker's reply. An {@link IOException} or {@link TimeoutException} is still thrown, since the client raises
     * them for a failed close as well, so a connection that drops while this call is closing can end in either.
     */
    @Override
    public void close() throws IOException, TimeoutException {
        shutdown = true;
        publisher.close();
    }

    public static final class Builder {
        private final Connection connection;
        private final DestinationResolver<RabbitMqDestination> resolver;
        private Duration acknowledgementTimeout = Duration.ofSeconds(5);
        private RetryStrategy retryStrategy = defaultRetryStrategy();
        private RabbitMqUnroutablePolicy unroutablePolicy = RabbitMqUnroutablePolicy.FAIL;
        private RabbitMqOutboundMapper outboundMapper = RabbitMqOutboundMapper.cloudEventHeaders();
        private RabbitMqSinkListener listener = new RabbitMqSinkListener() {
        };

        private Builder(Connection connection, DestinationResolver<RabbitMqDestination> resolver) {
            this.connection = requireNonNull(connection, "connection cannot be null");
            this.resolver = requireNonNull(resolver, DestinationResolver.class.getSimpleName() + " cannot be null");
        }

        /**
         * How long a single attempt of {@link #publish(CloudEvent)} waits for the broker's publisher confirm before
         * failing that attempt with {@link RabbitMqPublishTimeoutException}. Five seconds by default. This bounds
         * one confirm wait, not the call as a whole, since a failed attempt that {@link #retryStrategy(RetryStrategy)}
         * retries is followed by another wait of up to this same duration, and {@link #publish(CloudEvent)} itself is
         * bounded only by how long the sink stays open, not by this timeout. This is a timeout, not a switch. There
         * is deliberately no way to publish without waiting for it, for the reason {@link CloudEventSink}'s javadoc
         * gives, so a duration that truncates to zero or fewer milliseconds is refused rather than accepted and read
         * by the RabbitMQ client as "wait indefinitely".
         */
        public Builder acknowledgementTimeout(Duration acknowledgementTimeout) {
            requireNonNull(acknowledgementTimeout, "acknowledgementTimeout cannot be null");
            if (acknowledgementTimeout.toMillis() <= 0) {
                throw new IllegalArgumentException("acknowledgementTimeout must be at least 1 millisecond, was " + acknowledgementTimeout);
            }
            this.acknowledgementTimeout = acknowledgementTimeout;
            return this;
        }

        /**
         * How a transient publish failure is retried before {@link #publish(CloudEvent)} throws. Exponential
         * backoff from 100 ms up to 2 seconds by default, {@link CloudEventForwarder}'s own template for an
         * external store, retrying a {@link RabbitMqPublishException} only when it is not
         * {@link RabbitMqUnroutableEventException}, not {@link RabbitMqPublishTimeoutException} (excluded per ADR
         * 133), and not caused by a channel this client has already closed. Passing a {@link RetryStrategy} here
         * replaces that predicate too, so a caller that wants a wider retry configures its own. It never
         * substitutes for the acknowledgement wait {@link #acknowledgementTimeout(Duration)} configures.
         */
        public Builder retryStrategy(RetryStrategy retryStrategy) {
            this.retryStrategy = requireNonNull(retryStrategy, RetryStrategy.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * What {@link #publish(CloudEvent)} does when the broker returns a message because no queue is bound for its
         * routing key. {@link RabbitMqUnroutablePolicy#FAIL} by default, which throws
         * {@link RabbitMqUnroutableEventException}. {@link RabbitMqUnroutablePolicy#LOG_AND_CONTINUE} logs a warning
         * and returns instead, so the broker drops that one event and the sink goes on with the next. The policy
         * applies to every destination this sink publishes to.
         */
        public Builder onUnroutable(RabbitMqUnroutablePolicy unroutablePolicy) {
            this.unroutablePolicy = requireNonNull(unroutablePolicy, RabbitMqUnroutablePolicy.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * How the sink turns an event into the message it publishes. {@link RabbitMqOutboundMapper#cloudEventHeaders()}
         * by default. See {@link RabbitMqOutboundMapper} for what the sink adds to the mapped message and for how a
         * {@code null} result or an exception from the mapper is handled.
         */
        public Builder outboundMapper(RabbitMqOutboundMapper outboundMapper) {
            this.outboundMapper = requireNonNull(outboundMapper, RabbitMqOutboundMapper.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * Told how each publish attempt ended, for example to count publishes as metrics. Does nothing by default.
         * See {@link RabbitMqSinkListener} for when each method is called.
         */
        public Builder listener(RabbitMqSinkListener listener) {
            this.listener = requireNonNull(listener, RabbitMqSinkListener.class.getSimpleName() + " cannot be null");
            return this;
        }

        public RabbitMqCloudEventSink build() {
            RabbitMqConfirmPublisher publisher = new RabbitMqConfirmPublisher(connection, acknowledgementTimeout);
            return new RabbitMqCloudEventSink(resolver, retryStrategy, publisher, unroutablePolicy, outboundMapper, listener);
        }

        /**
         * Retries a {@link RabbitMqPublishException} that is neither {@link RabbitMqUnroutableEventException}
         * (a configuration bug, not a transient failure) nor caused by a {@link ShutdownSignalException}. The
         * channel behind a {@link ShutdownSignalException} is already retired before this predicate ever runs, and
         * after a channel-level shutdown it is replaced too, so a retry here would not be recovering anything, only
         * spending an attempt on a decision this sink already made. After a connection-level shutdown the
         * replacement could not be opened, and a retry fails until the caller's {@link Connection} reconnects. A
         * caller who wants that specific failure retried automatically opts in with its own {@link RetryStrategy}.
         * {@link RabbitMqPublishTimeoutException} is excluded too, per ADR 133, since an
         * expired acknowledgement timeout is for the caller to decide on, not for this retry to absorb. A wait
         * interrupted by {@link InterruptedException} is excluded as well, since the thread asked to stop is not
         * asking to try again. Whatever the resolver's {@code CloudEventTypeMapper} throws for a type it does not
         * recognise is not a {@link RabbitMqPublishException} at all, so it is never retried either.
         */
        private static RetryStrategy defaultRetryStrategy() {
            return RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f)
                    .retryIf(throwable -> throwable instanceof RabbitMqPublishException publishException
                            && !(publishException instanceof RabbitMqUnroutableEventException)
                            && !(publishException instanceof RabbitMqPublishTimeoutException)
                            && !(publishException.getCause() instanceof ShutdownSignalException)
                            && !(publishException.getCause() instanceof InterruptedException));
        }
    }
}

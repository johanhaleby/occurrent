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

import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.ShutdownSignalException;
import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.api.blocking.DestinationResolver;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqAdmissionGate;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqBuildHolder;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumerRecovery;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFence;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqLocalRetries.ReceivedDelivery;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqLocalRetries;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceListenerCalls;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqTeardown;
import org.occurrent.filter.Filter;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.Deque;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * Feeds a RabbitMQ queue into a {@link PushSubscriptionModel}, the CloudEvent-level consume side ADR 133 decision 1
 * describes. Rebuilds each message as a {@link CloudEvent} through its {@link RabbitMqInboundMapper}, by default
 * the one that reads the headers {@link RabbitMqCloudEventMapper} writes, hands it to
 * {@link PushSubscriptionModel#acceptOrDefer(CloudEvent)}, and acknowledges only once the {@link RoutingOutcome}
 * that call returns says the event was actually consumed.
 * <p>
 * <strong>Holds a {@link PushSubscriptionModel}, never a {@link CatchupThenPushSubscriptionModel}.</strong> ADR 133
 * decision 1 is explicit that a source feeds the live model, not the catch-up wrapper in front of it, since a
 * {@code CatchupThenPushSubscriptionModel} is not itself a push target: it composes a {@link PushSubscriptionModel}
 * as a constructor argument and replays history through it before handing over. An application that wants catch-up
 * builds one from the same {@link PushSubscriptionModel} this source is given, in front of it, not instead of it.
 * <p>
 * <strong>Acknowledgement.</strong> A message for which {@code acceptOrDefer(...)} throws (a handler
 * exception, or a subscription filter that failed to evaluate) goes through the failure policy below, and is
 * acknowledged only once a {@link DeliveryFailurePolicy#PARK} of it is confirmed. A normal return is decided by
 * {@link RoutingOutcome#disposition()} alone, so this source acknowledges an outcome exactly when
 * {@link RoutingOutcome#mayAcknowledge()} answers true for it.
 * {@link RoutingOutcome.Disposition#HOLD} holds the delivery unacknowledged and paces it rather than sending it
 * through a failure policy, see below, and {@link RoutingOutcome.Disposition#STOP} stops this source for good, also
 * below. {@link RoutingOutcome#NOT_DELIVERABLE}, a refusal the model does not promise is permanent, goes through the
 * failure policy like an exception. With {@link DeliveryFailurePolicy#PARK}, the source publishes to the parking
 * destination and acknowledges the original after confirmation. A normal return with {@link RoutingOutcome#DEFERRED}, a
 * {@link CatchupThenPushSubscriptionModel} wrapping {@code model} still replaying or draining, say, also never
 * acknowledges. It is held unacknowledged the same way and released with requeue on the next poll, bypassing
 * {@link DeliveryFailurePolicy} entirely, since nothing here is broken, only not ready yet, and {@code PARK} exists for
 * failures, not for pacing.
 * <p>
 * <strong>Topology.</strong> By default this source declares its own queue (durable, not exclusive, not
 * auto-delete) and binds it to {@link Builder#bindings(Set)} if given, or else to
 * {@link DestinationResolver#destinationsFor(SubscriptionFilter)} for {@link Builder#bindingFilter(SubscriptionFilter)}
 * if given (falling back to {@link DestinationResolver#catchAllDestination()} when the resolver cannot narrow it),
 * or else to {@link DestinationResolver#catchAllDestination()} outright. {@link Builder#declareTopology(boolean)
 * declareTopology(false)} skips all of this for a deployment whose platform team owns the queue and its bindings
 * itself, per #415. A binding only narrows what arrives. A {@link SubscriptionFilter} on anything other than the
 * event type is invisible to it, and {@code acceptOrDefer(...)} still applies the subscription's own filter
 * regardless of what was bound. RabbitMQ delivers a published message only to the queues bound at that moment, so an
 * event published before the queue and its bindings exist never reaches this queue. {@link Builder#build()} calls
 * {@link PushSubscriptionModel#liveFeedReady()} on {@code model} once the queue is declared and bound, and a
 * {@link CatchupThenPushSubscriptionModel} in front of {@code model} doesn't read the event store before that call. So
 * this source can be built before or after that catch-up's {@code subscribe}, and an event published before the bind
 * is still in the history the replay reads. That call can't be undone, so when {@code build()} reaches it after a
 * catch-up on {@code model} has passed the model's live feed fence, the build throws an
 * {@link IllegalStateException}, whether or not that catch-up has read the event store yet. An event stored after the
 * read and published before the queue is bound would reach neither the replay nor the queue. Build every source on
 * {@code model} before its catch-up starts. To recover from that {@link IllegalStateException}, build every source
 * before its catch-up starts and follow the upgrade guide section "How to recover from a refused build". In a Spring
 * Boot application, the javadoc of
 * {@code RabbitMqCloudEventSourceFactory} says what an annotated subscription does when this source isn't built yet.
 * A subscription on {@code model} with no catch-up in front reads no history, so for it the queue and its bindings
 * have to exist before the first event it should get is published. With {@code declareTopology(false)} the build
 * declares nothing, so whoever owns the topology creates the queue and its bindings before this source is built. The
 * broker returns a {@code mandatory} publish, the kind {@link RabbitMqCloudEventSink} makes, as unroutable only when
 * no queue matches it, so a publish that some other queue matches succeeds without reporting that this queue is
 * missing.
 * <p>
 * <strong>The queue keeps what is published to it before the ready.</strong> This source consumes nothing until
 * {@link PushSubscriptionModel#liveFeedReady()} on {@code model} has been accepted, so an event published to the queue
 * before then waits on the queue until this source starts consuming. In both topology modes the queue has to exist
 * and keep those events, or they are lost. A queue whose message TTL or length limit drops them before this
 * source consumes them loses them. With {@code declareTopology(false)} the build checks with a passive declare that the
 * queue exists, and fails when it is missing.
 * <p>
 * <strong>{@link Builder#build()} retries a broker briefly unreachable, per #867, on the {@code Connection} it was
 * given.</strong> Opening the channel, declaring the queue and its bindings, and setting QoS all happen inside
 * {@link Builder#retryStrategy(RetryStrategy)}, exponential backoff from 100 ms up to 2 seconds by default, ten
 * attempts in total, every one of them against that same supplied {@code Connection}. {@code build()} never
 * creates or reconnects the {@code Connection} itself, so this survives only a broker briefly unreachable while
 * that {@code Connection}'s own automatic recovery is what is reopening it. A {@code Connection} with automatic
 * recovery disabled, or a broker still unreachable when the {@code Connection} was created in the first place,
 * stays dead for every attempt. See that method's own javadoc for exactly what is retried and what is refused
 * immediately.
 * <p>
 * <strong>Each source handles its deliveries on a thread of its own.</strong> The RabbitMQ client calls every consumer
 * on a connection from one shared pool, so this source only hands a delivery over to its own worker thread there and
 * returns. A handler that blocks, waiting on a database that is down say, holds up only the source it belongs to,
 * never another source built on the same {@link Connection}. That one thread handles deliveries one at a time and in
 * the order the broker first sent them, and about {@link Builder#prefetchCount(int)} of them wait for it. An {@code Error}
 * a handler throws, {@link AssertionError} aside, a checked exception it throws, which a handler written in Kotlin
 * has nothing to declare and nothing to stop it from doing, or an acknowledgement this source cannot issue for a
 * reason other than a connection recovery, stops this source and closes its channel, which puts the delivery back on
 * the queue.
 * <p>
 * <strong>Coarse lifecycle.</strong> A background poll, {@link Builder#pollInterval(Duration)} apart (one second by
 * default), reads {@link PushSubscriptionModel#subscriptionIds()} and {@link PushSubscriptionModel#isRunning(String)}
 * and starts or cancels this source's own AMQP consumer to match: consuming while the model has a running
 * subscription, not consuming otherwise. This is deliberately coarse, a small delay either way is harmless, and it
 * exists so this source never feeds a stopped or paused model, which per ADR 85 and ADR 104 drops the event rather
 * than holding it. Never used to decide a single message, that decision comes from the {@link RoutingOutcome} above.
 * The same poll also reads {@link Builder#readinessSource(Predicate)} for the subscription id, {@code true} by
 * default, so this source pulls fewer messages off the queue while a {@link CatchupThenPushSubscriptionModel}
 * wrapping {@code model} is still replaying or draining into it, cutting down on {@link RoutingOutcome#DEFERRED}
 * redeliveries during a replay. Pacing only: {@link RoutingOutcome#DEFERRED} is what keeps this source correct with
 * no {@code readinessSource} configured at all, just noisier, and even that noise is bounded on its own. A
 * {@code DEFERRED} delivery is held unacked rather than nacked immediately, so with {@link Builder#prefetchCount(int)}
 * left at its default of one, the broker sends nothing further on this consumer until the next poll releases it,
 * which is what bounds a replay with no {@code readinessSource} configured to at most one redelivery per
 * {@link Builder#pollInterval(Duration)} (or {@code prefetchCount} many, configured above the default) rather than
 * refusing and requeuing continuously for the whole replay. See {@link Builder#readinessSource(Predicate)} for how
 * to wire it.
 * <p>
 * <strong>{@link RoutingOutcome#UNAVAILABLE} is paced exactly like {@link RoutingOutcome#DEFERRED}, never sent
 * through {@link DeliveryFailurePolicy}.</strong> That outcome says nothing was in a position to be asked, the sole
 * subscription paused, the model not running, or nothing registered at all, and it never comes with an exception.
 * Earlier revisions of this source re-read the model's own running state at this point to cancel the consumer
 * immediately. That re-read raced this source's own {@link #stopPermanently()} for the same delivery tag, since
 * both a lifecycle check and a permanent stop can be deciding the same tag's fate at once. Held and released the
 * same way and on the same schedule as {@code DEFERRED} instead, bypassing {@link DeliveryFailurePolicy} entirely.
 * Nothing here is broken, only not deliverable right now, and {@code PARK} exists for failures, not for pacing. See
 * {@code heldDeferredDeliveryTags}'s own javadoc for the pacing mechanism itself.
 * <p>
 * <strong>A permanently failed catch-up stops this source, it does not park or redeliver into it.</strong> A
 * {@link CatchupThenPushSubscriptionModel} wrapping {@code model} whose replay has permanently failed refuses
 * every later live event before attempting any dispatch, and an event whose handler throws a
 * {@link RuntimeException} after that failure. {@code acceptOrDefer(...)} returns either refusal as
 * {@link RoutingOutcome#REFUSED}, unless the subscription was cancelled or the model shut down while the call ran.
 * No other refusal returns that outcome, so this source decides on it alone. A handler whose own catch-up is fine
 * and that reached into some other permanently failed engine throws instead, and goes through
 * {@link DeliveryFailurePolicy} like any other handler failure.
 * <p>
 * On {@link RoutingOutcome#REFUSED} this source logs at error once and stops consuming for good.
 * {@link #stopPermanently()} cancels the consumer, releases every tag this source is still holding
 * (negatively acknowledged with requeue), and closes the consume channel, all under the same
 * lock, in that order. Closing the channel also requeues the triggering delivery itself, along with anything else
 * still unacknowledged on it, RabbitMQ's own guarantee for a closed channel, so this source never has to
 * acknowledge that delivery tag by hand once a permanent stop has decided to close the channel out from under it.
 * Bypasses {@link DeliveryFailurePolicy} entirely the same way {@link RoutingOutcome#DEFERRED} already does, so
 * every message this permanent stop touches stays visibly on the original queue rather than being parked or
 * committed into the same permanent refusal.
 * <p>
 * <strong>Retries of failed deliveries.</strong> With {@link DeliveryFailurePolicy#REDELIVER}, a failed delivery stays
 * on the channel without an acknowledgement, and the source offers it to its worker on the next poll. Later deliveries can start while the retry
 * waits, within the configured prefetch limit. When the source retires a consumer, it returns that
 * consumer's waiting retries to the broker. A delivery still failing when {@link Builder#localRetryWindow(Duration)}
 * has passed since it arrived goes back to the broker once, so its delivery tag doesn't outlive the broker's
 * {@code consumer_timeout}, and the broker delivers it again.
 * <p>
 * <strong>A delivery tag from before an automatic connection recovery is acted on like any other.</strong> The
 * RabbitMQ client already refuses to act on one for you. Every channel a {@code Recoverable} connection hands out
 * offsets its own delivery tags past everything the channel it replaced ever issued, so {@code basicAck} and
 * {@code basicNack} send nothing at all for a tag from the dead channel. A connection that never recovers
 * automatically cannot produce such a tag either, since its channel stays dead and no further delivery arrives on
 * it.
 * <p>
 * <strong>A delivery finishing while the connection is down is left for RabbitMQ to deliver again.</strong> Its
 * acknowledgement cannot be sent, since the channel it would go on is closed, and RabbitMQ has put the delivery back on
 * the queue for the dropped connection. On a connection with automatic recovery this source logs that at {@code warn}
 * and keeps its channel, and the recovered channel delivers the message again once the recovery has registered the
 * consumer on it. With topology recovery turned on, which a {@code ConnectionFactory} has by default, the client
 * registers the consumer. With it turned off this source registers a new consumer on its first poll after the
 * recovery has finished, once the worker has no delivery left from the old one. Stopping instead would mean closing the
 * channel, which takes it out of the connection's recovery, so this source would never consume again while every other
 * source on the connection did. A connection without automatic recovery never comes back, so on one of those this
 * source stops for good, as it does for an {@link Error} a handler throws, an {@link AssertionError} aside, which goes
 * through {@link DeliveryFailurePolicy} like any other handler failure.
 * <p>
 * This source also stops for good on its next poll, also when it holds no delivery, when its channel is closed and
 * nothing reopens it. The broker closes the channel after a delivery outlived the broker's {@code consumer_timeout},
 * say, and nothing reopens the client's own channel of a connection without automatic recovery. On a channel that
 * wraps the client's own and isn't {@code Recoverable}, a connection close that amqp-client's default
 * recovery-triggering condition accepts doesn't stop this source, whether or not anything underneath recovers, since a
 * recovery may reopen the channel. If nothing reopens it, this source stays up and consumes nothing. This source logs
 * a warning when it's built on such a channel.
 * <p>
 * Under {@link DeliveryFailurePolicy#PARK} that costs one duplicate. A delivery that fails while the connection is
 * recovering is published to the parking destination, and the acknowledgement that normally follows the park does
 * nothing, so RabbitMQ requeues the message as well. You end up with a parked copy and a copy still on the original
 * queue, which is the same at-least-once delivery this source gives you everywhere else. A delivery still waiting
 * for the worker thread when its channel shuts down is not handled at all, and neither is one the client hands this
 * source after that, since RabbitMQ delivers it again on the recovered channel. On a channel that wraps the client's
 * own, one the client hands over after the shutdown is still handled, and RabbitMQ may deliver that message again.
 * On the client's own channel that also happens when two client threads close it at once, a read failure and a write
 * failure say, and the one that starts the recovery gets ahead of the other one's shutdown listeners. A delivery read
 * in that gap can still start.
 * This source decides whether to start a delivery once, before mapping it. A shutdown after that check does
 * not stop the mapping or the handler, and RabbitMQ, which put the message back on the queue when the channel closed,
 * delivers it again too.
 * <p>
 * This source judges recovery by amqp-client's default recovery-triggering condition, since the client doesn't expose
 * the one a connection was built with. On a connection whose {@code ConnectionFactory} was given a condition of its own
 * with {@code setConnectionRecoveryTriggeringCondition}, this source stays up and consumes nothing after a close that
 * condition rejects and the default accepts. <a href="https://github.com/johanhaleby/occurrent/issues/1353">#1353</a>
 * proposes letting you give this source that condition.
 */
public final class RabbitMqCloudEventSource implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RabbitMqCloudEventSource.class);

    private final PushSubscriptionModel model;
    private final Channel consumeChannel;
    private final String queue;
    private final int prefetchCount;
    private final Duration pollInterval;
    private final RabbitMqDeliveryFailureAction failureAction;
    private final Predicate<String> readinessSource;
    private final ScheduledExecutorService scheduler;
    // The worker reads it before every delivery starts. stopPermanently() and close() stop it, onChannelShutdown
    // reports each shutdown of the channel, and the worker's own shutdown listener raises its cutoff.
    private final RabbitMqDeliveryFence fence;
    private final RabbitMqDeliveryWorker worker;
    private final Duration closeTimeout;
    private final RabbitMqInboundMapper inboundMapper;
    private final RabbitMqSourceListenerCalls listener;
    // The poll waits here until the build admits this source after its accepted ready, or abandons it
    private final RabbitMqAdmissionGate gate;

    private final Lock consumeLock = new ReentrantLock();
    private final AtomicReference<@Nullable String> consumerTag = new AtomicReference<>();
    private final RabbitMqConsumerRecovery consumerRecovery;

    // Appended to (never under consumeLock) by handleDelivery the instant a delivery reports DEFERRED or a
    // UNAVAILABLE, in place of nacking it there and then. With prefetchCount == 1 (the default) the
    // broker sends nothing further on this consumer once a delivery is left unacked, so the churn stops at that
    // instant with no cancel involved at all. Configured above 1, up to that many can be held between releases,
    // since that many can be outstanding at once. reconcileConsumption, on its own poll thread, releases a snapshot
    // of what is here under its own lock at the start of every poll, and again only right before it starts a
    // consumer, when none is there to send a released delivery straight back. That bounds this to at most one
    // redelivery per pollInterval per unit of prefetchCount, by construction, rather than racing a scheduled cancel
    // against however fast the broker itself round-trips a nack. A deque rather than a single held tag, so a source
    // configured with prefetchCount above 1 never drops an earlier held tag under a later one, and a failed release
    // can push a tag back to the front rather than only ever appending to the back. See handleDelivery and
    // releaseHeldDeferredDelivery.
    private final Deque<Long> heldDeferredDeliveryTags = new ConcurrentLinkedDeque<>();
    private final AtomicLong channelShutdowns = new AtomicLong();
    private final RabbitMqLocalRetries localRetries;
    private final Deque<Long> heldFailedDeliveryTags = new ConcurrentLinkedDeque<>();
    private volatile boolean permanentlyStopped;
    // Set first thing in close(), which sets permanentlyStopped too, so status() tells the two apart
    private volatile boolean closed;
    // Raised by onChannelShutdown for every close of the channel that a connection recovery reopens. The client adds the
    // listener again to every channel a recovery opens, so this counts each drop, and the end of a recovery counts
    // nothing.
    private final AtomicLong connectionDrops = new AtomicLong();
    // A close of the channel that no recovery reopens, see RabbitMqDeliveryFailureAction#isClosedForGood. The next poll
    // stops this source.
    private volatile @Nullable ShutdownSignalException closedForGood;
    // An IOException from a nack or an ack on a recovering connection, which a failed socket write throws and so does a
    // TrafficListener or MetricsCollector written in Kotlin. Judged by stopUnlessConnectionDropped. The time is the
    // oldest unresolved failure's, and the drop count is the highest one read before an unresolved failure's call. A
    // drop after that read requeued every delivery the failures were for. Under consumeLock.
    private boolean unexplainedFailure;
    private long unexplainedFailureNanos;
    private long dropsBeforeUnexplainedFailure;
    // When close() has to give up on a delivery, which is at this moment. Published before close() starts waiting and
    // read under consumeLock, so a handler that returns around the deadline either acknowledges before it or is
    // fenced by it, rather than racing a flag close() would set afterwards. A park or acknowledgement that already
    // holds the lock finishes, since the handler returned before it started. Long.MAX_VALUE until close() runs.
    private final AtomicLong closeDeadlineNanos = new AtomicLong(Long.MAX_VALUE);

    // Package-private rather than private so RabbitMqCloudEventSourceOutcomeRoutingTest can build one over a
    // mocked Channel. Nothing here talks to a broker, the builder's own start(..) does that.
    RabbitMqCloudEventSource(PushSubscriptionModel model, Channel consumeChannel,
                                      String queue, int prefetchCount, Duration pollInterval, RabbitMqDeliveryFailureAction failureAction,
                                      Predicate<String> readinessSource, Duration closeTimeout) {
        this(model, consumeChannel, queue, prefetchCount, pollInterval, failureAction, readinessSource, closeTimeout,
                RabbitMqInboundMapper.cloudEventHeaders());
    }

    RabbitMqCloudEventSource(PushSubscriptionModel model, Channel consumeChannel,
                                      String queue, int prefetchCount, Duration pollInterval, RabbitMqDeliveryFailureAction failureAction,
                                      Predicate<String> readinessSource, Duration closeTimeout, RabbitMqInboundMapper inboundMapper) {
        this(model, consumeChannel, queue, prefetchCount, pollInterval, failureAction, readinessSource, closeTimeout,
                inboundMapper, RabbitMqSourceListenerCalls.none());
    }

    // The listener is the one failureAction was built with, so both report to the same one. Admitted, since a source made
    // here rather than by a build has no ready to wait for.
    RabbitMqCloudEventSource(PushSubscriptionModel model, Channel consumeChannel,
                                      String queue, int prefetchCount, Duration pollInterval, RabbitMqDeliveryFailureAction failureAction,
                                      Predicate<String> readinessSource, Duration closeTimeout, RabbitMqInboundMapper inboundMapper,
                                      RabbitMqSourceListenerCalls listener) {
        this(model, consumeChannel, queue, prefetchCount, pollInterval, failureAction, readinessSource, closeTimeout,
                inboundMapper, listener, RabbitMqDeliveryFence.forChannel(consumeChannel));
    }

    private RabbitMqCloudEventSource(PushSubscriptionModel model, Channel consumeChannel,
                                     String queue, int prefetchCount, Duration pollInterval, RabbitMqDeliveryFailureAction failureAction,
                                     Predicate<String> readinessSource, Duration closeTimeout, RabbitMqInboundMapper inboundMapper,
                                     RabbitMqSourceListenerCalls listener, RabbitMqDeliveryFence fence) {
        this(model, consumeChannel, queue, prefetchCount, pollInterval, failureAction, readinessSource, closeTimeout,
                inboundMapper, listener, fence, defaultWorker(queue, fence));
    }

    // Takes the worker so a test can spy on it, and the fence that worker reads, so this source feeds that one
    RabbitMqCloudEventSource(PushSubscriptionModel model, Channel consumeChannel,
                                      String queue, int prefetchCount, Duration pollInterval, RabbitMqDeliveryFailureAction failureAction,
                                      Predicate<String> readinessSource, Duration closeTimeout, RabbitMqInboundMapper inboundMapper,
                                      RabbitMqSourceListenerCalls listener, RabbitMqDeliveryFence fence, RabbitMqDeliveryWorker worker) {
        this(model, consumeChannel, queue, prefetchCount, pollInterval, failureAction, readinessSource, closeTimeout,
                inboundMapper, listener, RabbitMqAdmissionGate.admitted(), defaultPollScheduler(queue), fence, worker,
                RabbitMqLocalRetries.DEFAULT_WINDOW);
    }

    private RabbitMqCloudEventSource(PushSubscriptionModel model, Channel consumeChannel,
                                     String queue, int prefetchCount, Duration pollInterval, RabbitMqDeliveryFailureAction failureAction,
                                     Predicate<String> readinessSource, Duration closeTimeout, RabbitMqInboundMapper inboundMapper,
                                     RabbitMqSourceListenerCalls listener, RabbitMqAdmissionGate gate,
                                     ScheduledExecutorService scheduler, RabbitMqDeliveryFence fence, RabbitMqDeliveryWorker worker,
                                     Duration localRetryWindow) {
        this.gate = gate;
        this.listener = listener;
        this.inboundMapper = inboundMapper;
        this.model = model;
        this.consumeChannel = consumeChannel;
        this.queue = queue;
        this.prefetchCount = prefetchCount;
        this.pollInterval = pollInterval;
        this.failureAction = failureAction;
        this.readinessSource = readinessSource;
        this.scheduler = scheduler;
        this.fence = fence;
        this.worker = worker;
        this.consumerRecovery = new RabbitMqConsumerRecovery(consumerTag, queue, log);
        this.localRetries = new RabbitMqLocalRetries(consumeLock, worker, consumerTag::get, channelShutdowns::get,
                heldFailedDeliveryTags::addLast, localRetryWindow, System::nanoTime);
        this.closeTimeout = closeTimeout;
        consumeChannel.addShutdownListener(this::onChannelShutdown);
    }

    private static RabbitMqDeliveryWorker defaultWorker(String queue, RabbitMqDeliveryFence fence) {
        return new RabbitMqDeliveryWorker("rabbitmq-cloudevent-source-worker-" + queue, queue, log, fence);
    }

    private static ScheduledExecutorService defaultPollScheduler(String queue) {
        return Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "rabbitmq-cloudevent-source-" + queue);
            thread.setDaemon(true);
            return thread;
        });
    }

    // Three volatile reads, no lock and no broker call. A source whose ready was accepted and that is closed or stopped
    // for good answers with the failure build() throws, any other answers null.
    private @Nullable RabbitMqSourceException stoppedAfterReady() {
        boolean wasClosed = closed;
        ShutdownSignalException signal = closedForGood;
        if (!wasClosed && !permanentlyStopped && signal == null) {
            return null;
        }
        String message = sourceName() + " had its liveFeedReady() accepted by the model, and has since "
                + (wasClosed ? "been closed" : "stopped for good") + ". This build() opens no second source, since the "
                + "model's live feed fence has passed and refuses a second liveFeedReady(). Restart the application, or "
                + "create a new model or feed and build every source on it before its catch-up starts.";
        return signal == null ? new RabbitMqSourceException(message) : new RabbitMqSourceException(message, signal);
    }

    private String sourceName() {
        return sourceName(queue);
    }

    private static String sourceName(String queue) {
        return "RabbitMqCloudEventSource on queue \"" + queue + "\"";
    }

    // Runs on a thread of the client, so it only records the close for the poll and the fence to act on. The fence
    // counts it first, since on a wrapper channel connectionDrops and closedForGood can both miss a close a recovery
    // underneath reopens.
    private void onChannelShutdown(ShutdownSignalException cause) {
        fence.channelShutDown();
        channelShutdowns.incrementAndGet();
        if (failureAction.isLostToConnectionRecovery(cause)) {
            connectionDrops.incrementAndGet();
        } else if (failureAction.isClosedForGood(cause)) {
            closedForGood = cause;
            fence.channelClosedForGood();
        }
    }

    /**
     * @param connection     The connection this source creates its own {@link Channel} on for consuming, declaring
     *                       topology, and acknowledging.
     * @param model          The live model this source feeds. Never a {@link CatchupThenPushSubscriptionModel}, see
     *                       the class javadoc.
     * @param queue          The queue this source consumes from, and declares unless {@link Builder#declareTopology(boolean)}
     *                       is set to {@code false}.
     */
    public static Builder builder(Connection connection, PushSubscriptionModel model, String queue) {
        return new Builder(connection, model, queue);
    }

    private void start(Builder builder, Set<RabbitMqDestination> destinations, RabbitMqBuildHolder<RabbitMqCloudEventSource> holder) {
        try {
            if (builder.declareTopology) {
                consumeChannel.queueDeclare(queue, true, false, false, null);
                for (RabbitMqDestination destination : destinations) {
                    consumeChannel.queueBind(queue, destination.exchange(), destination.routingKey());
                }
            } else {
                // A missing queue fails the build here rather than losing what is published before it exists
                consumeChannel.queueDeclarePassive(queue);
            }
            consumeChannel.basicQos(prefetchCount);
        } catch (IOException e) {
            throw new RabbitMqSourceException("Failed to declare topology for queue \"" + queue + "\"", e);
        }
        worker.discardOnRecovery(consumeChannel);
        consumerRecovery.attachTo(builder.connection, consumeChannel);
        if (failureAction.mayHideRecovery()) {
            log.warn("The channel of the source on queue \"{}\" is a {}, which is neither Recoverable nor the client's own "
                    + "channel, so after a connection close that amqp-client's default recovery-triggering condition "
                    + "accepts, the source can't tell whether a recovery is going to reopen the channel. Such a close doesn't "
                    + "stop the source, and a dropped connection while it acknowledges or holds a delivery does. When the "
                    + "connection isn't the AutorecoveringConnection itself either, the source stops consuming after a "
                    + "recovery with topology recovery turned off. Build the source with the AutorecoveringConnection itself.",
                    queue, consumeChannel.getClass().getName());
        }
        // The first poll waits at the gate, so nothing is consumed before the ready below is accepted
        scheduler.scheduleWithFixedDelay(this::reconcileConsumption, 0, pollInterval.toMillis(), TimeUnit.MILLISECONDS);
        // Last that can fail, so a declare or a bind that threw never tells the model its queue is in place
        try {
            model.liveFeedReady();
        } catch (IllegalStateException refused) {
            throw holder.terminal(new IllegalStateException(sourceName() + ": " + refused.getMessage(), refused));
        }
        gate.admit();
    }

    // Coarse lifecycle control, per the class javadoc: consumes while the model has a running subscription and
    // readinessSource agrees, not otherwise, checked on a fixed poll rather than on every message. subscriptionIds()
    // has at most one element by ADR 90 (PushSubscriptionModel declares Consumers.ONE), so there is never an
    // ambiguity about which id to ask isRunning(...) or readinessSource about.
    //
    // Also releases every delivery handleDelivery holds unacknowledged, on every pass. The first release runs before
    // the model and readinessSource are read, so a readinessSource that keeps throwing can't leave a held delivery
    // unanswered until the broker's consumer_timeout closes the channel. The second lock section re-runs the stop
    // checks, since the source may have stopped in between. Before it starts a consumer it reads worker.isIdle() and
    // then releases again, so a delivery held before that read goes back first and one held after it makes the read
    // false. A poll that cancelled a consumer starts none, since a delivery sent to that consumer can still reach the
    // worker after basicCancel returns.
    private void reconcileConsumption() {
        // Abandoned, or interrupted by the scheduler's shutdown, ends this poll without consuming
        if (!gate.awaitDecision()) {
            return;
        }
        try {
            consumeLock.lock();
            try {
                if (permanentlyStopped || stopIfClosedForGood() || stopUnlessConnectionDropped()) {
                    return;
                }
                releaseHeldDeliveriesOrStop();
                // A release whose nack failed stops the source
                if (permanentlyStopped) {
                    return;
                }
            } finally {
                consumeLock.unlock();
            }
            Set<String> subscriptionIds = model.subscriptionIds();
            String subscriptionId = subscriptionIds.isEmpty() ? null : subscriptionIds.iterator().next();
            boolean shouldConsume = !permanentlyStopped && subscriptionId != null && model.isRunning(subscriptionId) && readinessSource.test(subscriptionId);
            consumeLock.lock();
            try {
                // A stop or a close since the first section must not be followed by a basicConsume
                if (permanentlyStopped || stopIfClosedForGood() || stopUnlessConnectionDropped()) {
                    return;
                }
                String tag = consumerTag.get();
                if (!shouldConsume && tag != null) {
                    consumerRecovery.retire(tag);
                }
                // A cancel that throws ends the poll, and the next poll's first release returns what was held since the
                // first section. A consumer the cancel did not reach can hand a released delivery straight back
                long cancelsBefore = consumerRecovery.cancelsSent();
                boolean noneRetired = consumerRecovery.cancelRetired(consumeChannel);
                boolean cancelledAConsumer = consumerRecovery.cancelsSent() != cancelsBefore;
                // With no consumer to start, what was held since the first section waits for the next poll, so a
                // delivery that comes straight back after the first release is not returned twice in one poll
                if (!noneRetired || cancelledAConsumer || !shouldConsume || consumerTag.get() != null) {
                    return;
                }
                // Read before the release, since a task holds its delivery before the worker stops counting it
                boolean idle = worker.isIdle();
                releaseHeldDeliveriesOrStop();
                if (permanentlyStopped || !idle) {
                    return;
                }
                consumerRecovery.consume(() -> consumeChannel.basicConsume(queue, false, this::submitDelivery, this::handleCancel));
            } finally {
                consumeLock.unlock();
            }
        } catch (Throwable e) {
            // Throwable rather than the IOException and RuntimeException this used to name, because anything escaping
            // this method cancels the scheduled poll for good. The source would never start or cancel a consumer
            // again, and a held delivery would sit unacknowledged with nothing left to release it, all without a word.
            // Two things reach that. A readinessSource written in Kotlin throws a checked exception through the
            // Predicate this source calls it behind, and an Error out of anything called here does the same. An
            // OutOfMemoryError is swallowed along with the rest, the same as the saga timer poll's own wrapper, since
            // keeping the poll alive is worth more than passing a failure on to a scheduled task that does nothing
            // with it.
            log.warn("Failed to reconcile consumption for queue \"{}\" against the subscription model's running state. " +
                    "Retrying on the next poll.", queue, e);
        }
    }

    // Under consumeLock. A release that may have sent its nack can't be retried, since a second nack for a tag makes the
    // broker close the channel, and can't be left either, since at the default prefetchCount of one the broker sends
    // nothing further. Closing the channel requeues it.
    private void releaseHeldDeliveriesOrStop() {
        // Read after each release takes its snapshot, so every tag it finds was held before the read, and a drop counted
        // during the first release can't explain a failure for a tag the second one finds
        localRetries.reconcile();
        AtomicLong dropsBeforeRelease = new AtomicLong();
        Runnable readDrops = () -> dropsBeforeRelease.set(connectionDrops.get());
        try {
            releaseHeldDeferredDelivery(readDrops);
            releaseHeldFailedDelivery(readDrops);
        } catch (Throwable e) {
            boolean lostToConnectionRecovery = failureAction.isLostToConnectionRecovery(e);
            if (nackNotSent(e) && lostToConnectionRecovery) {
                throw e;
            }
            if (lostToConnectionRecovery) {
                log.warn("Releasing a held delivery on queue \"{}\" failed with an IOException, which a dropped connection "
                        + "throws. Unless the connection drops within a poll interval, this source then stops and closes the "
                        + "channel, which puts that delivery back on the queue.", queue, e);
                awaitConnectionDrop(dropsBeforeRelease.get());
                return;
            }
            if (nackNotSent(e)) {
                log.error("Releasing a held delivery on queue \"{}\" failed because its channel is closed, and the "
                        + "connection is not going to recover it. Stopping this source. Closing the channel put that "
                        + "delivery back on the queue.", queue, e);
            } else {
                log.error("Releasing a held delivery on queue \"{}\" failed, and the negative acknowledgement may or may "
                        + "not have been sent. Stopping this source and closing its channel, which puts that delivery back "
                        + "on the queue.", queue, e);
            }
            stopPermanently();
        }
    }

    // Under consumeLock. dropsBeforeCall is read after the delivery arrived and before the call that failed, so a drop
    // counted since then came after the delivery, and the broker requeued it. A later failure with the same read keeps
    // the time of the first, so a stream of failures can't put the judgement off. A higher read means a drop since the
    // first failure's read, which requeued that delivery, so the later failure gets a poll interval of its own.
    private void awaitConnectionDrop(long dropsBeforeCall) {
        if (!unexplainedFailure || dropsBeforeCall > dropsBeforeUnexplainedFailure) {
            unexplainedFailure = true;
            unexplainedFailureNanos = System.nanoTime();
            dropsBeforeUnexplainedFailure = dropsBeforeCall;
        }
    }

    // Under consumeLock. A failed flush to the socket of a recovering connection shuts the connection down within
    // milliseconds, and the broker requeues every unacknowledged delivery on it. No drop a full poll interval after the
    // oldest failure, counted since the highest read before a failure's call, means an IOException came from somewhere
    // else, and a delivery may sit unanswered. Stopping closes the channel, which requeues it. Returns whether this
    // source stopped.
    private boolean stopUnlessConnectionDropped() {
        if (!unexplainedFailure || System.nanoTime() - unexplainedFailureNanos < pollInterval.toNanos()) {
            return false;
        }
        unexplainedFailure = false;
        if (connectionDrops.get() != dropsBeforeUnexplainedFailure) {
            return false;
        }
        log.error("A negative acknowledgement or an acknowledgement on queue \"{}\" failed with an IOException, and the "
                + "connection under its channel did not drop, so the frame may or may not have been sent. Stopping this "
                + "source and closing its channel, which puts that delivery back on the queue.", queue);
        stopPermanently();
        return true;
    }

    // Under consumeLock. The broker closes a channel after a channel error, such as 406 PRECONDITION_FAILED when a
    // delivery outlives consumer_timeout, and nothing reopens it. With nothing held, no release or acknowledgement
    // would notice, and this source would stay silent and consume nothing. Returns whether this source stopped.
    private boolean stopIfClosedForGood() {
        ShutdownSignalException cause = closedForGood;
        if (cause == null) {
            return false;
        }
        if (cause.isInitiatedByApplication()) {
            log.warn("The channel of queue \"{}\" was closed by the application, or its connection was. Stopping this "
                    + "source. Closing the channel put every delivery this source had not acknowledged back on the queue.",
                    queue);
        } else {
            log.error("The channel of queue \"{}\" was closed, and the connection is not going to reopen it. Stopping "
                    + "this source. Closing the channel put every delivery this source had not acknowledged back on the "
                    + "queue.", queue, cause);
        }
        stopPermanently();
        return true;
    }

    // Nacks (with requeue) a snapshot of what handleDelivery left held, if anything, bypassing DeliveryFailurePolicy
    // exactly as the DEFERRED branch there always has. Always called under consumeLock, since it issues a
    // blocking Channel call per held tag. With prefetchCount == 1 (the default), the broker sends nothing further
    // on this consumer between a delivery being held and this releasing it. Called at the start of every poll, and a
    // second time only right before the poll starts a consumer, when none is there to send the delivery straight
    // back, which bounds a DEFERRED delivery to at most one redelivery per poll interval by construction, not a race
    // against however fast the broker itself round-trips a nack.
    //
    // The snapshot size is read once, up front, rather than draining until empty: a nack this loop issues can
    // cause an immediate redelivery whose DEFERRED handleDelivery call appends a fresh tag to this same deque
    // while this loop is still running, and draining until empty would nack that fresh tag too, in the same
    // pass, collapsing the at-most-one-per-poll-interval bound this exists to keep. A tag appended mid-loop waits
    // for the next poll instead.
    //
    // A nack that failed on a closed channel never drops the tag it was for. It goes back to the front, ahead of
    // whatever this pass has not gotten to yet, and this pass stops rather than trying the next slot. The next poll
    // retries it while the connection recovers, and stops this source otherwise. Any other failure may come before the
    // frame is written, from an application's TrafficListener, or after it, from its MetricsCollector, an IOException
    // that basicNack declares included. The tag is not put back, see releaseHeldDeliveriesOrStop.
    private void releaseHeldDeferredDelivery(Runnable afterSnapshot) {
        releaseHeldDeferredDelivery(heldDeferredDeliveryTags, afterSnapshot, failureAction::redeliver);
    }

    // Releases a REDELIVER-policy failure paced behind heldFailedDeliveryTags, the same mechanism and the same
    // once-per-poll bound as releaseHeldDeferredDelivery(Runnable) above, see that field's own javadoc.
    // failureAction.redeliverFailure, not the plain redeliver() heldDeferredDeliveryTags releases through: this
    // deque holds a genuine failure, and redeliverFailure logs the one warn line that failure needs, where
    // heldDeferredDeliveryTags' own pacing releases (DEFERRED and UNAVAILABLE) are not failures
    // and stay silent.
    private void releaseHeldFailedDelivery(Runnable afterSnapshot) {
        releaseHeldDeferredDelivery(heldFailedDeliveryTags, afterSnapshot, failureAction::redeliverFailure);
    }

    // Package-private and static, parameterized on the deque and the release call, so this source's redelivery
    // bookkeeping is directly testable with a stub that throws on demand, no real Channel or broker required.
    // Always called under consumeLock. afterSnapshot runs once the snapshot is taken and before the first release.
    static void releaseHeldDeferredDelivery(Deque<Long> heldDeferredDeliveryTags, Runnable afterSnapshot, LongConsumer redeliver) {
        int snapshotCount = heldDeferredDeliveryTags.size();
        afterSnapshot.run();
        for (int i = 0; i < snapshotCount; i++) {
            Long heldDeliveryTag = heldDeferredDeliveryTags.pollFirst();
            if (heldDeliveryTag == null) {
                return;
            }
            try {
                redeliver.accept(heldDeliveryTag);
            } catch (RuntimeException e) {
                if (nackNotSent(e)) {
                    // Without it nothing would nack the tag, and at the default prefetchCount of one the broker sends
                    // the consumer nothing further.
                    heldDeferredDeliveryTags.offerFirst(heldDeliveryTag);
                }
                // Anything else may have been thrown after the nack was sent, and a second nack for the same tag
                // makes the broker close the channel, so that tag is not put back.
                throw e;
            }
        }
    }

    // How a nack that was not sent fails. AMQChannel.transmit throws it from ensureIsOpen before it writes anything.
    // An IOException, which failureAction wraps in RabbitMqSourceException, doesn't show that. ChannelN.basicNack
    // calls the application's MetricsCollector after it writes the frame, and one written in Kotlin can throw a
    // checked IOException there.
    static boolean nackNotSent(Throwable failure) {
        return failure instanceof ShutdownSignalException;
    }

    private void handleCancel(String cancelledConsumerTag) {
        consumerRecovery.brokerCancelled(cancelledConsumerTag);
    }

    // Runs on the client's shared consumer thread, so it only hands the delivery to this source's own worker.
    private void submitDelivery(String deliveryConsumerTag, Delivery delivery) {
        var received = localRetries.received(deliveryConsumerTag, delivery);
        worker.submit(received.tag(), () -> handleDeliveryOrStop(received));
    }

    // A RuntimeException or an AssertionError a handler throws never escapes handleDelivery, so anything escaping it
    // is an Error the handler threw, a checked exception it threw, or an acknowledgement this source could not issue.
    // Throwable rather than the exception types javac allows here, because a handler written in Kotlin has no checked
    // exception to declare and throws one straight through the Java interface this source calls it behind. An
    // acknowledgement that failed because the connection dropped and is being recovered does not
    // stop this source, since RabbitMQ puts the delivery back on the queue when the connection drops, and closing this
    // channel would take it out of the connection's recovery so the source never consumed again. Anything else stops
    // this source and closes the channel, which is what puts the delivery back on the queue. Without that the delivery
    // would sit unacknowledged on a consumer the broker sends nothing further to.
    // A failure after this source has already stopped does not stop it again. It is logged at debug when the handler
    // was interrupted or close() has stopped waiting for it, and at warn otherwise, since nothing else reports it then.
    // An interrupt is passed on to the thread. Not rethrown, since rethrowing would only end the worker thread.
    private void handleDeliveryOrStop(ReceivedDelivery received) {
        long deliveryTag = received.tag();
        // Before the acknowledgement, and after the delivery arrived, see awaitConnectionDrop
        long dropsBeforeAcknowledging = connectionDrops.get();
        try {
            handleDelivery(received);
        } catch (Throwable e) {
            if (permanentlyStopped) {
                boolean interrupted = e instanceof InterruptedException || Thread.currentThread().isInterrupted();
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (interrupted || closeDeadlinePassed()) {
                    log.debug("Handling delivery tag {} on queue \"{}\" failed outside this source's delivery failure "
                            + "policy after close() stopped waiting for it.", deliveryTag, queue, e);
                } else {
                    log.warn("Handling delivery tag {} on queue \"{}\" failed outside this source's delivery failure "
                            + "policy after this source had stopped. Closing its channel puts that delivery back on the "
                            + "queue.", deliveryTag, queue, e);
                }
                return;
            }
            if (failureAction.isLostToConnectionRecovery(e) && e instanceof ShutdownSignalException) {
                log.warn("The connection under queue \"{}\" dropped before delivery tag {} could be acknowledged or "
                        + "rejected. RabbitMQ puts it back on the queue, and this source receives it again once a "
                        + "consumer is registered on the recovered channel.",
                        queue, deliveryTag, e);
                return;
            }
            if (failureAction.isLostToConnectionRecovery(e)) {
                log.warn("Acknowledging or rejecting delivery tag {} on queue \"{}\" failed with an IOException, which a "
                        + "dropped connection throws. Unless the connection drops within a poll interval, this source then "
                        + "stops and closes the channel, which puts that delivery back on the queue.",
                        deliveryTag, queue, e);
                consumeLock.lock();
                try {
                    awaitConnectionDrop(dropsBeforeAcknowledging);
                } finally {
                    consumeLock.unlock();
                }
                return;
            }
            log.error("Handling delivery tag {} on queue \"{}\" failed outside this source's delivery failure policy. "
                    + "Stopping this source and closing its channel, which puts that delivery back on the queue.",
                    deliveryTag, queue, e);
            stopPermanently();
        }
    }

    private void handleDelivery(ReceivedDelivery received) {
        Delivery delivery = received.delivery();
        long deliveryTag = received.tag();
        CloudEvent cloudEvent;
        try {
            cloudEvent = inboundMapper.toCloudEvent(received.attemptProperties(), received.attemptBody());
            if (cloudEvent == null) {
                throw new IllegalStateException("The " + RabbitMqInboundMapper.class.getSimpleName() + " returned null");
            }
        } catch (Exception | AssertionError e) {
            if (e instanceof InterruptedException) {
                // A sneaky throw, since the mapper declares no checked exception. Only close() interrupts this thread
                Thread.currentThread().interrupt();
            }
            log.debug("Failed to rebuild a CloudEvent from a message on queue \"{}\", delivery tag {}.", queue, deliveryTag, e);
            routeFailure(received, deliveryTag, delivery.getProperties(), delivery.getBody(), e);
            return;
        }
        RoutingOutcome outcome;
        try {
            outcome = model.acceptOrDefer(cloudEvent);
        } catch (RuntimeException | AssertionError e) {
            // Catches AssertionError too, since a filter or the handler can throw one, and it belongs in the failure
            // policy like any other handler failure. Any other Error stops this source instead, see
            // handleDeliveryOrStop. Only a filter or a handler failure throws, a refusal comes back as an outcome.
            log.debug("A filter or handler failed for a message on queue \"{}\", delivery tag {}.", queue, deliveryTag, e);
            routeFailure(received, deliveryTag, delivery.getProperties(), delivery.getBody(), e);
            return;
        }
        route(received, outcome, deliveryTag, delivery.getProperties(), delivery.getBody());
    }

    // Acts on one outcome and reports which of the four dispositions it acted on. Package-private, and returning
    // that disposition rather than nothing, so RabbitMqCloudEventSourceOutcomeRoutingTest can drive all six
    // outcomes through it with no broker behind it. A switch expression rather than a switch statement because
    // javac only checks an expression for exhaustiveness, so a statement here would compile clean with a
    // disposition missing.
    RoutingOutcome.Disposition route(RoutingOutcome outcome, long deliveryTag, BasicProperties properties, byte[] body) {
        return route(null, outcome, deliveryTag, properties, body);
    }

    private RoutingOutcome.Disposition route(@Nullable ReceivedDelivery received, RoutingOutcome outcome,
                                             long deliveryTag, BasicProperties properties, byte[] body) {
        return switch (outcome.disposition()) {
            case ACKNOWLEDGE -> {
                ackNow(deliveryTag);
                yield RoutingOutcome.Disposition.ACKNOWLEDGE;
            }
            case HOLD -> {
                // DEFERRED (a catch-up-then-live wrapper still replaying or draining) and UNAVAILABLE
                // (the sole subscription paused, or the model not running at all) are paced identically, held
                // unacked rather than nacked here, so with prefetchCount == 1 (the default) the broker sends
                // nothing further on this consumer until reconcileConsumption's own poll releases it, at most once
                // per pollInterval. An earlier revision of this source cancelled its own consumer and redelivered
                // a lifecycle state immediately instead, to keep it visible sooner than a full pollInterval away,
                // and that immediate cancel-and-redeliver raced this source's own stopPermanently() for the same
                // delivery tag, since both a lifecycle check and a permanent stop can be deciding the same tag's
                // fate at once, so it is gone. Never takes consumeLock here, this callback can run concurrently
                // with reconcileConsumption, which already holds it across a blocking AMQP call, so this only ever
                // hands the tag off for that poll thread to act on instead.
                heldDeferredDeliveryTags.add(deliveryTag);
                yield RoutingOutcome.Disposition.HOLD;
            }
            case FAIL -> {
                // NOT_DELIVERABLE, a refusal the model does not promise is permanent
                log.debug("A message on queue \"{}\", delivery tag {}, could not be delivered. Routing it " +
                        "through the configured delivery failure policy.", queue, deliveryTag);
                routeFailure(received, deliveryTag, properties, body, null);
                yield RoutingOutcome.Disposition.FAIL;
            }
            case STOP -> {
                // REFUSED, a catch-up wrapping this source's model has failed for good. Stopped rather than routed
                // through the failure policy, because offering the message again gets the same refusal. See the
                // class javadoc.
                log.error("A catch-up wrapping this source's model has permanently failed, refusing delivery tag {} "
                        + "on queue \"{}\". Stopping this source rather than parking or redelivering into the same "
                        + "refusal. That tag, and every other tag this source is still holding, is requeued by the "
                        + "channel this permanent stop closes, so it stays visible on the queue until the wrapper's "
                        + "catch-up is fixed and restarted.", deliveryTag, queue);
                stopPermanently();
                yield RoutingOutcome.Disposition.STOP;
            }
        };
    }

    // Under consumeLock, the lock reconcileConsumption also holds across its own blocking Channel calls, so two
    // threads never talk to consumeChannel at once. The listener runs after the lock is released.
    private void ackNow(long deliveryTag) {
        consumeLock.lock();
        try {
            if (closeDeadlinePassed()) {
                return;
            }
            failureAction.ack(deliveryTag);
        } finally {
            consumeLock.unlock();
        }
        listener.delivered();
    }

    private void routeFailure(@Nullable ReceivedDelivery received, long deliveryTag, BasicProperties properties,
                              byte[] body, @Nullable Throwable failure) {
        listener.failed(failure);
        if (failureAction.policy() == DeliveryFailurePolicy.REDELIVER) {
            if (received == null) {
                heldFailedDeliveryTags.add(deliveryTag);
            } else {
                localRetries.retain(received, () -> handleDeliveryOrStop(received));
            }
        } else {
            consumeLock.lock();
            try {
                if (closeDeadlinePassed()) {
                    return;
                }
                failureAction.apply(deliveryTag, properties, body);
            } finally {
                consumeLock.unlock();
            }
        }
    }

    // Stops the worker from starting another delivery, cancels this source's own consumer, releases every tag this
    // source is still holding, and closes the channel, in that order, all under the same lock, then stops the coarse
    // poll for good. Closing the channel here, rather than leaving that to close() as an earlier revision did, is what
    // keeps a permanent stop from leaving an already-held tag stuck. The poll this method also shuts down was the only
    // thing that would otherwise ever release it, and with prefetchCount above the default of one an earlier held
    // delivery could sit invisible on this consumer indefinitely if nothing forced it back onto the queue. Closing an
    // already-closing or already-closed channel is tolerated the same as close() already tolerates it, since an
    // application may still call close() afterward.
    private void stopPermanently() {
        consumeLock.lock();
        // Every step runs, also after one throws, since the channel close is what requeues a held delivery and the
        // poll and the worker still need stopping. The first failure is thrown with the later ones suppressed on it.
        new RabbitMqTeardown(null)
                // Set under the same lock reconcileConsumption() reads it under, so whichever of the two takes the
                // lock first decides the consumer's fate before the other reads the flag. The fence stops in the same
                // step, so no delivery starts once the flag is set.
                .run(() -> {
                    permanentlyStopped = true;
                    fence.stop();
                })
                // Before the channel close requeues a delivery the client may still dispatch, like close() does
                .run(worker::stopAcceptingWork)
                .run(consumerRecovery::detach)
                .run(this::cancelConsumerWhileStopping)
                .run(this::releaseHeldIgnoringFailure)
                .run(this::closeChannelIgnoringFailure)
                .run(consumeLock::unlock)
                .run(scheduler::shutdown)
                .finish();
    }

    private void cancelConsumerWhileStopping() {
        String tag = consumerTag.getAndSet(null);
        if (tag != null) {
            try {
                consumeChannel.basicCancel(tag);
            } catch (AlreadyClosedException e) {
                // A closed channel has no consumer left at the broker
                log.debug("Didn't cancel the consumer on queue \"{}\" while stopping permanently, since its channel is "
                        + "closed.", queue, e);
            } catch (IOException | RuntimeException e) {
                log.warn("Failed to cancel the consumer on queue \"{}\" while stopping permanently.", queue, e);
            }
        }
    }

    // Best effort, the channel close that follows requeues whatever this could not release.
    private void releaseHeldIgnoringFailure() {
        localRetries.releaseAll();
        try {
            releaseHeldDeferredDelivery(() -> { });
        } catch (RuntimeException ignored) {
            // See above
        }
        try {
            releaseHeldFailedDelivery(() -> { });
        } catch (RuntimeException ignored) {
            // See above
        }
    }

    // Best effort, mirroring close()'s own channel teardown. The channel is going away either way, and an
    // already-failed or already-closed channel has nothing further this source can do about it. RuntimeException
    // also catches ShutdownSignalException, which extends it.
    private void closeChannelIgnoringFailure() {
        try {
            consumeChannel.close();
        } catch (IOException | TimeoutException | RuntimeException ignored) {
            // See above.
        }
    }

    /**
     * Whether this source still works. {@link RabbitMqSourceStatus#CLOSED} once {@link #close()} has started,
     * {@link RabbitMqSourceStatus#STOPPED} once the source has stopped for good on its own, and
     * {@link RabbitMqSourceStatus#OPEN} otherwise. {@code OPEN} includes a source waiting for its subscription to
     * start or to be ready, and one whose connection is down, which {@link #isConnected()} tells.
     * A channel that closed for good stops the source on its next poll, so this can say {@code OPEN} for up to
     * one {@link Builder#pollInterval(Duration)} after it.
     */
    public RabbitMqSourceStatus status() {
        // permanentlyStopped first, since close() sets closed before it, so a close in between reads as CLOSED
        boolean stopped = permanentlyStopped;
        if (closed) {
            return RabbitMqSourceStatus.CLOSED;
        }
        return stopped ? RabbitMqSourceStatus.STOPPED : RabbitMqSourceStatus.OPEN;
    }

    /**
     * Whether the connection under this source's channel is open. {@code false} while an automatic connection
     * recovery is under way, and {@code true} again once it has reopened the channel.
     */
    public boolean isConnected() {
        Connection connection = consumeChannel.getConnection();
        return connection != null && connection.isOpen();
    }

    /**
     * Stops the background poll, cancels this source's consumer if it has one, waits up to
     * {@link Builder#closeTimeout(Duration)} for a delivery already being handled to finish, releases any
     * {@code DEFERRED} delivery still held unacked, and closes the {@link Channel} (and, with
     * {@link DeliveryFailurePolicy#PARK}, the parking sink) this source created. Does not close the
     * {@link Connection} it was built from.
     * <p>
     * A delivery that arrived but was not yet being handled is not started, and a handler still running after
     * {@code closeTimeout} is interrupted and logged at {@code warn}. Neither was acknowledged, so closing the channel
     * puts both back on the queue and they are delivered again. Nothing acknowledges or parks a delivery once that
     * deadline has passed, so a handler finishing just after it has its delivery redelivered rather than committed.
     * The same holds from the moment this method stops waiting early, which happens when the calling thread is
     * interrupted or when a handler is closing its own source.
     * Called from inside a handler, this method does not wait for that handler, since it is the one calling.
     * <p>
     * A handler that ignores its interrupt keeps running after this returns, so whatever it writes is written
     * whenever it finishes, which for a source built again on the same queue in the same process can be after events
     * that later source has already handled. {@code closeTimeout} bounds how long this waits for a handler and for the lock, not
     * how long the method takes, since closing the channel and the parking sink happens after that deadline.
     * <p>
     * Releasing a held delivery here is belt and braces rather than load bearing: closing a channel with an
     * unacked delivery on it already requeues that delivery at the broker on its own, so skipping this line would
     * still leave nothing stuck. Doing it explicitly means a delivery this source is holding is redelivered the
     * instant this method runs rather than whenever the broker notices the channel is gone.
     * <p>
     * A source closed after its {@link PushSubscriptionModel#liveFeedReady()} was accepted is not built again by the
     * {@link Builder#build()} that made it. A build that finds its source closed when its retry ends throws instead of
     * returning it, see {@link Builder#build()}.
     */
    @Override
    public void close() {
        long deadline = System.nanoTime() + RabbitMqTeardown.timeoutNanos(closeTimeout);
        // Stays false when the wait throws, so a handler that may still be running is fenced and interrupted
        boolean[] workerFinished = {false};
        // Every step runs, also after one throws, like stopPermanently()'s. The first failure is thrown with the later
        // ones suppressed on it.
        closed = true;
        // No delivery starts once close() has begun
        fence.stop();
        new RabbitMqTeardown(null)
                .run(() -> bringCloseDeadlineForwardTo(deadline))
                .run(scheduler::shutdownNow)
                // Stops a poll that is already running from starting a new consumer while this waits for the worker.
                .run(() -> permanentlyStopped = true)
                // Before the cancel, since a delivery the client has already dispatched could otherwise reach an idle
                // worker and start a handler while this is closing.
                .run(worker::stopAcceptingWork)
                .run(consumerRecovery::detach)
                // Each step under consumeLock is skipped once closeTimeout has run out, since the worker can hold that
                // lock while a park waits for its confirm. Closing the channel cancels the consumer and requeues the rest.
                .run(() -> underLockBefore(deadline, this::cancelConsumerOnClose))
                .run(() -> workerFinished[0] = worker.stop(remainingUntil(deadline)))
                .run(() -> {
                    if (!workerFinished[0] || worker.isWorkerThread()) {
                        // The teardown goes ahead with a delivery still running, either because the wait ended early
                        // or because a handler is closing its own source, so fence the acknowledgement from here
                        // rather than at a deadline that may still be in the future.
                        bringCloseDeadlineForwardTo(System.nanoTime());
                    }
                })
                .run(() -> {
                    if (!workerFinished[0] && !worker.isWorkerThread()) {
                        worker.interruptRunningWork(closeTimeout);
                    }
                })
                .run(() -> underLockBefore(deadline, this::releaseHeldIgnoringFailure))
                .run(this::closeChannelIgnoringIoFailure)
                .run(failureAction::close)
                .finish();
    }

    private void cancelConsumerOnClose() {
        String tag = consumerTag.getAndSet(null);
        if (tag != null) {
            try {
                consumeChannel.basicCancel(tag);
            } catch (IOException | RuntimeException ignored) {
                // Best effort, the channel is about to be closed either way
            }
        }
    }

    private void underLockBefore(long deadlineNanos, Runnable step) {
        if (lockBefore(deadlineNanos)) {
            try {
                step.run();
            } finally {
                consumeLock.unlock();
            }
        }
    }

    private void closeChannelIgnoringIoFailure() {
        try {
            consumeChannel.close();
        } catch (IOException | ShutdownSignalException | TimeoutException ignored) {
            // Best effort, mirroring RabbitMqCloudEventSink#close's own channel teardown.
        }
    }

    // Only ever moved earlier, so a second close() cannot push a deadline the first one has already passed back into
    // the future and let a handler that ignored its interrupt acknowledge after all.
    private void bringCloseDeadlineForwardTo(long deadlineNanos) {
        closeDeadlineNanos.accumulateAndGet(deadlineNanos,
                (current, candidate) -> current == Long.MAX_VALUE || candidate - current < 0 ? candidate : current);
    }

    private boolean closeDeadlinePassed() {
        long deadline = closeDeadlineNanos.get();
        return deadline != Long.MAX_VALUE && System.nanoTime() - deadline >= 0;
    }

    private boolean lockBefore(long deadlineNanos) {
        try {
            return consumeLock.tryLock(Math.max(0, deadlineNanos - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private static Duration remainingUntil(long deadlineNanos) {
        return Duration.ofNanos(Math.max(0, deadlineNanos - System.nanoTime()));
    }

    public static final class Builder {
        private final Connection connection;
        private final PushSubscriptionModel model;
        private final String queue;
        private @Nullable DestinationResolver<RabbitMqDestination> resolver;
        private @Nullable SubscriptionFilter bindingFilter;
        private @Nullable Set<RabbitMqDestination> bindings;
        private boolean declareTopology = true;
        private DeliveryFailurePolicy deliveryFailurePolicy = DeliveryFailurePolicy.REDELIVER;
        private @Nullable RabbitMqDestination parkingDestination;
        private Duration pollInterval = Duration.ofSeconds(1);
        private int prefetchCount = 1;
        private Predicate<String> readinessSource = subscriptionId -> true;
        private Duration closeTimeout = Duration.ofSeconds(30);
        private Duration localRetryWindow = RabbitMqLocalRetries.DEFAULT_WINDOW;
        private RetryStrategy retryStrategy;
        private RabbitMqInboundMapper inboundMapper = RabbitMqInboundMapper.cloudEventHeaders();
        private RabbitMqSourceListener listener = new RabbitMqSourceListener() {
        };
        private @Nullable Supplier<ScheduledExecutorService> pollScheduler;

        private Builder(Connection connection, PushSubscriptionModel model, String queue) {
            this.connection = requireNonNull(connection, "connection cannot be null");
            this.model = requireNonNull(model, PushSubscriptionModel.class.getSimpleName() + " cannot be null");
            this.queue = requireNonNull(queue, "queue cannot be null");
            this.retryStrategy = defaultRetryStrategy(queue);
        }

        /**
         * Derives the queue's bindings from {@link #bindingFilter(SubscriptionFilter)} or, absent one, from
         * {@link DestinationResolver#catchAllDestination()}. Required unless {@link #bindings(Set)} is given or
         * {@link #declareTopology(boolean)} is set to {@code false}.
         */
        public Builder resolver(DestinationResolver<RabbitMqDestination> resolver) {
            this.resolver = requireNonNull(resolver, DestinationResolver.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * Narrows the declared bindings to {@link DestinationResolver#destinationsFor(SubscriptionFilter)} for this
         * filter, falling back to {@link DestinationResolver#catchAllDestination()} when the resolver cannot derive
         * one. Requires {@link #resolver(DestinationResolver)}. Per ADR 133 decision 5, this filter narrows what
         * arrives. It must be at least as inclusive as the subscription's own filter, or events the subscription
         * would have accepted never arrive at all.
         */
        public Builder bindingFilter(SubscriptionFilter bindingFilter) {
            this.bindingFilter = requireNonNull(bindingFilter, "bindingFilter cannot be null");
            return this;
        }

        /**
         * The same narrowing for a plain {@link Filter}, wrapped in an {@link AgnosticSubscriptionFilter} so it
         * applies whichever event store the events came from. Pass a {@link SubscriptionFilter} instead when the
         * narrowing has to be stream-specific or DCB-specific.
         */
        public Builder bindingFilter(Filter bindingFilter) {
            requireNonNull(bindingFilter, "bindingFilter cannot be null");
            return bindingFilter(AgnosticSubscriptionFilter.filter(bindingFilter));
        }

        /**
         * Declares exactly these bindings instead of deriving any from a resolver, the explicit escape hatch for a
         * binding scheme a resolver cannot express.
         */
        public Builder bindings(Set<RabbitMqDestination> bindings) {
            this.bindings = Set.copyOf(requireNonNull(bindings, "bindings cannot be null"));
            return this;
        }

        /**
         * Whether this source declares its queue and bindings at all. {@code true} by default. Set to {@code false}
         * for a deployment whose platform team owns the queue and its bindings itself, per #415. This source then
         * only consumes from {@code queue} and never calls {@code queueDeclare} or {@code queueBind}. With
         * {@code false}, building this source creates nothing, so whoever owns the topology must create the queue and
         * every binding before this source is built. The Topology paragraph of the class javadoc says what is lost
         * otherwise.
         * <p>
         * With {@code false}, {@link #build()} checks that {@code queue} exists with a passive declare,
         * {@code queueDeclarePassive}, which creates nothing. A missing queue fails the build, and the default
         * {@link #retryStrategy(RetryStrategy)} does not retry the broker's {@code NOT_FOUND}. The user the {@code Connection} was opened with needs whatever permission
         * the broker asks for a passive declare of that queue.
         */
        public Builder declareTopology(boolean declareTopology) {
            this.declareTopology = declareTopology;
            return this;
        }

        /**
         * What this source does with a delivery it will not acknowledge. {@link DeliveryFailurePolicy#REDELIVER} by
         * default.
         */
        public Builder onDeliveryFailure(DeliveryFailurePolicy deliveryFailurePolicy) {
            this.deliveryFailurePolicy = requireNonNull(deliveryFailurePolicy, DeliveryFailurePolicy.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * The destination {@link DeliveryFailurePolicy#PARK} publishes a failed delivery to. Required when
         * {@link #onDeliveryFailure(DeliveryFailurePolicy)} is {@code PARK} ({@link #build()} refuses otherwise).
         * Given without {@code PARK}, this is accepted but unused, not refused, the same choice
         * {@link RabbitMqDeliveryFailureAction#create(Connection, Channel, DeliveryFailurePolicy, RabbitMqDestination, Logger)}
         * makes and documents, so switching {@link #onDeliveryFailure} back to {@code REDELIVER} in application
         * config never has to strip this call out along with it.
         */
        public Builder parkingDestination(RabbitMqDestination parkingDestination) {
            this.parkingDestination = requireNonNull(parkingDestination, "parkingDestination cannot be null");
            return this;
        }

        /**
         * How often the coarse lifecycle poll checks the model's running state. One second by default. A small
         * delay is harmless, see the class javadoc, so this rarely needs changing.
         */
        public Builder pollInterval(Duration pollInterval) {
            requireNonNull(pollInterval, "pollInterval cannot be null");
            if (pollInterval.toMillis() <= 0) {
                throw new IllegalArgumentException("pollInterval must be at least 1 millisecond, was " + pollInterval);
            }
            this.pollInterval = pollInterval;
            return this;
        }

        /**
         * How many unacknowledged deliveries this source allows itself at once. One by default. This source handles
         * its deliveries one at a time and in order on its own thread whatever this is set to, so raising it only
         * lets more of them wait in memory for that thread, which is also how many a connection recovery or a
         * {@link RabbitMqCloudEventSource#close()} can hand back to the queue to be delivered again.
         */
        public Builder prefetchCount(int prefetchCount) {
            if (prefetchCount < 1) {
                throw new IllegalArgumentException("prefetchCount must be at least 1, was " + prefetchCount);
            }
            this.prefetchCount = prefetchCount;
            return this;
        }

        /**
         * Asked, alongside {@code model}'s own running state, on every coarse lifecycle poll (see the class
         * javadoc). {@code true} for every subscription id by default, which is exactly right for {@code model} fed
         * directly with no catch-up in front of it, or for {@code catchup = NONE}, since no wrapper exists there to
         * pace against.
         * <p>
         * A pacing hint only, never a correctness dependency: {@link RoutingOutcome#DEFERRED} is what keeps this
         * source correct against a {@link CatchupThenPushSubscriptionModel} wrapping {@code model} with no
         * {@code readinessSource} configured at all, refusing rather than acknowledging a message the wrapper is
         * still replaying or draining into, and redelivering it. Configuring this only cuts down on how often that
         * refuse-and-redeliver round trip happens during a replay. Wrap {@code model} in a
         * {@link CatchupThenPushSubscriptionModel} and pass {@code catchupThenPush::isReadyForLiveDelivery} here, so
         * this source stops pulling from the queue for as long as that wrapper's replay is still running or
         * draining, and resumes once it reaches live. Built by an {@code @Projection(source = PUSH)} or
         * {@code @Saga(source = PUSH)} bean instead of by hand, the wrapper is published as a Spring bean named
         * {@code "catchupThenPushSubscriptionModel-" + id}, so {@code applicationContext.getBean(name,
         * CatchupThenPushSubscriptionModel.class)::isReadyForLiveDelivery} reaches the same object, or, through the
         * RabbitMQ Spring Boot starter, wired automatically with no configuration at all.
         */
        public Builder readinessSource(Predicate<String> readinessSource) {
            this.readinessSource = requireNonNull(readinessSource, "readinessSource cannot be null");
            return this;
        }

        /**
         * How long {@link RabbitMqCloudEventSource#close()} waits for a delivery already being handled to finish.
         * Thirty seconds by default, the same as the Kafka sources. A handler still running after that is
         * interrupted, and its delivery goes back on the queue when the channel closes, so it is handled again. A
         * timeout longer than about 146 years counts as that long.
         */
        public Builder closeTimeout(Duration closeTimeout) {
            requireNonNull(closeTimeout, "closeTimeout cannot be null");
            if (closeTimeout.isNegative()) {
                throw new IllegalArgumentException("closeTimeout cannot be negative, was " + closeTimeout);
            }
            this.closeTimeout = closeTimeout;
            return this;
        }

        /**
         * How long this source retries a failed delivery itself under {@link DeliveryFailurePolicy#REDELIVER}, counted
         * from when the delivery arrived, before it returns the delivery to the broker once. Fifteen minutes by
         * default. RabbitMQ can close the channel of a delivery left unacknowledged longer than its
         * {@code consumer_timeout}, 30 minutes by default, and this source stops for good when it does. Keep this
         * window, plus the longest handler call and one {@link #pollInterval(Duration)}, below the timeout your broker
         * is configured with. Each return counts once against a quorum queue's delivery limit, and the broker
         * delivers the message again with a new window.
         */
        public Builder localRetryWindow(Duration localRetryWindow) {
            requireNonNull(localRetryWindow, "localRetryWindow cannot be null");
            if (localRetryWindow.toMillis() <= 0) {
                throw new IllegalArgumentException("localRetryWindow must be at least 1 millisecond, was " + localRetryWindow);
            }
            this.localRetryWindow = localRetryWindow;
            return this;
        }

        /**
         * How a broker briefly unreachable while {@link #build()} runs is retried before it throws. This retries
         * only opening a channel, declaring topology or checking that the queue exists, and setting QoS on the
         * {@code Connection} this builder was given. It neither creates nor reconnects that {@code Connection}, so surviving anything past the very
         * first attempt needs that {@code Connection}'s own automatic recovery already enabled. Exponential backoff from
         * 100 ms up to 2 seconds by default, ten attempts in total, matching the shape
         * {@code AGENTS.md} sets for every component that talks to an external store, capped at that count because a
         * {@link #build()} that never gives up turns a broker that is permanently misconfigured, a rejected
         * credential or a nonexistent vhost, into an application that hangs at startup with no diagnosis, which is
         * worse than the failure this retry exists to absorb. By default {@link #build()} logs each retried
         * attempt at {@code WARN} so a retrying startup is never mistaken for a hung one. A caller-supplied
         * {@link RetryStrategy} replaces that logging along with everything else this default configures. See
         * {@link RabbitMqBuildFailureClassifier} for exactly what is retried and what is refused immediately,
         * including under {@link org.occurrent.broker.api.blocking.DeliveryFailurePolicy#PARK}, where the parking
         * publisher's own channel can fail too. Never retries the {@link IllegalStateException} a missing
         * {@code resolver} or {@code parkingDestination} throws above, since that failure is identical on every
         * attempt regardless of the broker's state, and never any other {@link RuntimeException}, since that is a
         * bug this retry cannot fix by trying again. Passing a {@link RetryStrategy} here replaces that
         * classification too, so a caller that wants a different bound or a wider retry configures its own.
         * <p>
         * Whatever the strategy, three things are never retried. A {@link PushSubscriptionModel#liveFeedReady()}
         * that the model refuses ends the build, since every later attempt would be refused too. Once the model has
         * accepted an attempt's ready, that attempt's source is the build's source, and a later call of the
         * strategy gets that same source back rather than a new one, or the failure of {@link #build()} when that
         * source has been closed or has stopped for good since. And the retry ends when {@link #build()} ends, so a
         * strategy that calls again after that opens nothing and gets an {@link IllegalStateException}.
         * <p>
         * {@link #build()} waits for the strategy's callbacks, such as its {@code onRetryableError}. A callback that
         * waits for a catch-up on the same model can wait forever, since that catch-up does not read the event store
         * before a ready is accepted, and the ready comes from this build, which waits for the callback. Start the
         * catch-up after {@link #build()} returns.
         */
        public Builder retryStrategy(RetryStrategy retryStrategy) {
            this.retryStrategy = requireNonNull(retryStrategy, RetryStrategy.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * How the source turns a delivered message into a {@link CloudEvent}.
         * {@link RabbitMqInboundMapper#cloudEventHeaders()} by default. An exception from the mapper, or a
         * {@code null} result, is handled as a failed delivery by {@link #onDeliveryFailure(DeliveryFailurePolicy)}.
         */
        public Builder inboundMapper(RabbitMqInboundMapper inboundMapper) {
            this.inboundMapper = requireNonNull(inboundMapper, RabbitMqInboundMapper.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * Told what happened to each delivery, for example to count deliveries as metrics. Does nothing by default.
         * See {@link RabbitMqSourceListener} for when each method is called.
         */
        public Builder listener(RabbitMqSourceListener listener) {
            this.listener = requireNonNull(listener, RabbitMqSourceListener.class.getSimpleName() + " cannot be null");
            return this;
        }

        // Lets a test own the thread the poll runs on
        Builder pollScheduler(Supplier<ScheduledExecutorService> pollScheduler) {
            this.pollScheduler = requireNonNull(pollScheduler, "pollScheduler cannot be null");
            return this;
        }

        /**
         * Builds the source, declares or checks its queue, and calls {@link PushSubscriptionModel#liveFeedReady()} on
         * the model as the last step that can fail. The source consumes nothing before that call was accepted.
         * <p>
         * When the model refuses the call, because a catch-up on it has already passed its live feed fence, this throws an
         * {@link IllegalStateException} whose message is this source's type and queue followed by the model's own
         * message, which says how to recover, with the model's exception as its cause. The refusal is not retried.
         * <p>
         * When the source whose ready was accepted is found closed or stopped for good when the retry ends, this
         * throws a {@link RabbitMqSourceException} that says which, has the channel's shutdown signal as its
         * cause when there is one, and builds no second source, since the model would refuse its ready. Restart the
         * application, or create a new model or feed and build every source on it before its catch-up starts.
         * <p>
         * With {@link #declareTopology(boolean) declareTopology(false)} a queue that does not exist fails the build
         * with a {@link RabbitMqSourceException}.
         */
        public RabbitMqCloudEventSource build() {
            if (declareTopology && bindings == null && resolver == null) {
                throw new IllegalStateException("A resolver(...), or explicit bindings(...), is required unless declareTopology(false) is set");
            }
            if (deliveryFailurePolicy == DeliveryFailurePolicy.PARK && parkingDestination == null) {
                throw new IllegalStateException("A parkingDestination is required when onDeliveryFailure(PARK) is set");
            }
            Set<RabbitMqDestination> destinations = declareTopology
                    ? RabbitMqTopology.destinationsToBind(resolver, bindingFilter, bindings)
                    : Set.of();
            // retryStrategy wraps only this call, not the validation above: a failed validation throws the same
            // way on every attempt regardless of the broker's state, so retrying it would spend the whole backoff
            // window on a failure a retry can never fix. A failed attempt closes the local resources it opened,
            // the channel, the failure action, the scheduler, before rethrowing, but not a durable queue
            // declaration or binding it already completed on the broker. Redeclaring those on the next attempt
            // is a safe no-op, since queueDeclare and queueBind succeed again, unchanged, against a queue or
            // binding that already exists exactly as declared. The holder makes the calls serial, stores a refused
            // ready so the retry ends on it, and hands back the source whose ready was accepted.
            RabbitMqBuildHolder<RabbitMqCloudEventSource> holder =
                    new RabbitMqBuildHolder<>(sourceName(queue), RabbitMqCloudEventSource::stoppedAfterReady);
            AtomicInteger attempts = new AtomicInteger();
            Supplier<RabbitMqCloudEventSource> supplier = holder.supplier(() -> buildOnce(destinations, holder, attempts.incrementAndGet()));
            return holder.end(() -> retryStrategy.execute(supplier, holder.retryWhileNotTerminal()));
        }

        // Validated above, before opening anything: a failure past this point has a channel (and, under PARK, a
        // parking sink) already open, so every later failure path in this method closes what it opened rather
        // than leaking it. A source admitted after its accepted ready is the build's and is never closed here.
        private RabbitMqCloudEventSource buildOnce(Set<RabbitMqDestination> destinations,
                                                   RabbitMqBuildHolder<RabbitMqCloudEventSource> holder, int attempt) {
            Channel channel = openChannel(connection);
            RabbitMqDeliveryFailureAction failureAction = null;
            ScheduledExecutorService scheduler = null;
            RabbitMqCloudEventSource source = null;
            RabbitMqAdmissionGate gate = RabbitMqAdmissionGate.pending();
            try {
                RabbitMqSourceListenerCalls listenerCalls = new RabbitMqSourceListenerCalls(listener, queue, log);
                failureAction = RabbitMqDeliveryFailureAction.create(connection, channel, deliveryFailurePolicy, parkingDestination, log, listenerCalls);
                scheduler = pollScheduler == null ? defaultPollScheduler(queue) : pollScheduler.get();
                RabbitMqDeliveryFence fence = RabbitMqDeliveryFence.forChannel(channel);
                source = new RabbitMqCloudEventSource(model, channel, queue, prefetchCount,
                        pollInterval, failureAction, readinessSource, closeTimeout, inboundMapper, listenerCalls, gate, scheduler,
                        fence, defaultWorker(queue, fence), localRetryWindow);
                source.start(this, destinations, holder);
                return source;
            } catch (Throwable e) {
                if (source != null && gate.isAdmitted()) {
                    holder.holdAdmitted(source);
                } else {
                    unwind(e, queue, attempt, gate, channel, failureAction, scheduler, source);
                }
                throw e;
            }
        }

        /**
         * See {@link RabbitMqBuildFailureClassifier} for the classification and {@link #retryStrategy(RetryStrategy)}
         * for the rest of this default. Takes {@code queue} explicitly rather than reading the field: this runs
         * from the constructor, before the field assignment it would otherwise read completes.
         */
        private static RetryStrategy defaultRetryStrategy(String queue) {
            return RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0)
                    .maxAttempts(10)
                    .retryIf(RabbitMqBuildFailureClassifier::isTransient)
                    .onRetryableError((info, throwable) -> log.warn(
                            "Attempt {} of {} to build the RabbitMQ source for queue \"{}\" failed. Retrying in {}.",
                            info.getAttemptNumber(), info.getMaxAttempts(), queue, info.getBackoffBeforeNextRetryAttempt(), throwable));
        }

        private static Channel openChannel(Connection connection) {
            try {
                return connection.openChannel()
                        .orElseThrow(() -> new RabbitMqSourceException("No RabbitMQ channel number was available to create the source's channel on"));
            } catch (IOException e) {
                throw new RabbitMqSourceException("Failed to create the source's RabbitMQ channel", e);
            }
        }

        // Closes what an attempt that was never admitted opened. Every step runs whatever the one before it did, and a
        // step that fails is added to the attempt's failure as suppressed, so that failure stays the one thrown.
        // Abandoning comes first, so a poll waiting at the gate returns without consuming. The poll can already be
        // running when start() fails, after a refused ready or an Error, so the scheduler is shut down too.
        private static void unwind(Throwable failure, String queue, int attempt, RabbitMqAdmissionGate gate, Channel channel,
                                   @Nullable RabbitMqDeliveryFailureAction failureAction,
                                   @Nullable ScheduledExecutorService scheduler, @Nullable RabbitMqCloudEventSource source) {
            RabbitMqTeardown teardown = new RabbitMqTeardown(failure)
                    .run(gate::abandon)
                    .run(() -> closeConsumeChannel(channel, queue, attempt, failure));
            if (failureAction != null) {
                teardown.run(failureAction::close);
            }
            if (scheduler != null) {
                teardown.run(scheduler::shutdownNow);
            }
            if (source != null) {
                teardown.run(source.worker::stopAcceptingWork);
                teardown.run(source.consumerRecovery::detach);
            }
        }

        // A channel the broker already closed, after a 404 say, throws on close() too, so the note says what isOpen()
        // answered. Logged as well as suppressed, since a retry that then succeeds shows the failure it sits on to no
        // one but its error listener. A close that threw the attempt's own failure is only logged, since a note
        // caused by that failure and suppressed on it would point back at itself.
        private static void closeConsumeChannel(Channel channel, String queue, int attempt, Throwable failure) {
            try {
                channel.close();
            } catch (Throwable e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                boolean open = channel.isOpen();
                log.warn("Failed to close the consume channel {} of attempt {} to build the source on queue \"{}\" while "
                        + "unwinding that attempt. isOpen() answered {} after the close threw.", channel, attempt, queue, open, e);
                if (e == failure) {
                    return;
                }
                throw new RabbitMqSourceException("Attempt " + attempt + " to build the source on queue \"" + queue
                        + "\" failed to close its consume channel " + channel + " while unwinding. isOpen() answered "
                        + open + " after the close threw.", e);
            }
        }
    }
}

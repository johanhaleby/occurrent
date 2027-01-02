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

package org.occurrent.dsl.saga.blocking;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.command.CommandDispatcher;
import org.occurrent.dsl.saga.Saga;
import org.occurrent.dsl.saga.SagaInstances;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.SagaStateStoreSkippedInputs;
import org.occurrent.dsl.saga.internal.SagaFilters;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.Subscribable;
import org.occurrent.subscription.api.blocking.Subscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

/**
 * Runs a {@link Saga} as an asynchronous process manager fed by a subscription. It subscribes to the saga's events,
 * builds and persists per-instance state, dispatches the commands each reaction issues, and polls the state store for
 * due timers. It is the write-side counterpart of the read-side {@code ProjectionRunner}.
 * <p>
 * Pick the capability with the factory. {@link #agnostic(Subscribable, CloudEventConverter) agnostic} delivers both
 * stream-written and DCB-appended events, {@link #stream(Subscribable, CloudEventConverter) stream} delivers only the
 * stream-written ones. So to receive DCB-appended events, use {@code agnostic}. There is no DCB-only factory, because
 * DCB filtering is expressed as a {@code DcbCriteria} rather than the Occurrent {@link Filter} that a saga's handled
 * event types produce. Timers are polled from the {@link SagaStateStore} rather than scheduled through an external
 * scheduler, so a run needs no extra deadline infrastructure. The returned {@link SagaSubscription} owns the timer
 * poller, so close it to stop polling.
 *
 * <h2>Multi-instance timer polling</h2>
 * When the {@link Subscribable} is a competing-consumer model, only one instance handles the event path at a time. The
 * timer poller is not coordinated that way. Without help, every instance polls the shared store on its own interval and
 * multiplies the query load. Set a {@link CompetingConsumerStrategy} with
 * {@link #competingConsumerStrategy(CompetingConsumerStrategy)} and only the instance holding the saga's timer lease
 * polls. The others wake on their interval and do nothing without
 * touching the store. The lease uses its own key, separate from the event subscription's lease.
 * {@link SagaSubscription#close()} releases it once a running poll has ended, or after about 10 seconds if it has not,
 * so another instance takes over within roughly one lease period. Without a strategy the poller runs on every instance
 * (still correct through compare-and-set, just not coordinated).
 *
 * <h2>Failure handling differs between the two input paths</h2>
 * A failed input is handled differently on the event path and the timer path, and the difference matters when a
 * reaction or a dispatch throws.
 * <ul>
 *   <li><strong>Event path.</strong> A failure (including a {@link SagaConcurrencyException} once the retries are
 *       exhausted) propagates to the subscription model, and the whole step is retried wherever that model offers
 *       the event again. Whether it does is the model's own business. A push feed lets the listener decide, and on
 *       a broker source the choice is set with {@code DeliveryFailurePolicy}.
 *       <p>
 *       What a failing event holds up is decided by whatever feeds the subscription rather than by the runner, and
 *       {@link org.occurrent.dsl.saga.SagaStatus#QUARANTINED} says what that can be.
 *       <p>
 *       An instance that keeps failing is quarantined instead, after five minutes by default, and
 *       {@link SagaRunnerConfig#withQuarantineAfter(java.time.Duration)} sets another budget. Whether a failing event is considered
 *       for quarantine and whether a considered one is actually quarantined are separate conditions, and
 *       {@link org.occurrent.dsl.saga.SagaStatus#QUARANTINED} lists both. An instance can be past its budget and
 *       still {@code ACTIVE}, so read the instance's status rather than inferring it from the budget.
 *       <p>
 *       What is <em>not</em> among the conditions is what failed or where it was thrown, once the saga has worked out
 *       which instance the event belongs to. Every failure from there counts, from the redelivery check, {@code evolve},
 *       {@code react} and the dispatcher, to the store saving the result, and an {@code Error} counts the same as a
 *       {@code RuntimeException}. The one exclusion is a failure of the JVM rather than of the saga's work, which is
 *       {@link OutOfMemoryError} and nothing else. It says the process ran out of heap while this delivery held the
 *       thread, and any other delivery running then would have met the same thing.
 *       <p>
 *       An event the saga correlated is charged to that instance, and a quarantine records whichever event the instance
 *       is failing on then. Each failing event keeps its own clock, so an instance where two events fail in turn
 *       measures each from its own first failure, and the record names whichever event it stopped on. The quarantined
 *       instance stops there and records the events of the inputs it skips, and the event it stopped on.
 *       {@link SagaSubscription#release(String)} brings it back by replaying the event it stopped on and then those
 *       inputs, from the records, and {@code SagaStateStore.delete(sagaId)} is how you abandon it. Deleting it deletes
 *       the only copy the saga keeps of the events it skipped, so release it first when they matter.
 *       <p>
 *       An event the saga could <em>not</em> correlate, because the converter or the id extractor threw, is never let
 *       past, whatever the budget. Not being able to say which instance it belongs to does not mean it belongs to none,
 *       and once the subscription moved past it the next event for that instance would move the instance's watermark
 *       beyond it, so feeding it to the saga again would be ignored as a redelivery and the event would be lost. It is
 *       refused on every redelivery instead, as every version up to 0.33.0 did. Where the subscription offers it
 *       again, once the converter or the id extractor is repaired the event is applied in the order it was written,
 *       with nothing to feed again. What it holds up in the meantime is decided by whatever feeds the subscription, the
 *       same as for an instance that keeps failing. Whether it is offered again is the subscription model's to decide, and
 *       {@code DeliveryFailurePolicy} is where a broker source's choice is configured. The first
 *       failure is logged at WARN and, after that, at ERROR once per {@code quarantineAfter} when it is set or a
 *       fixed five-minute default when it is not, naming the event and the exception that stopped it, so that ERROR
 *       fires for as long as each offer of the event comes within twice that interval of the one before. A
 *       subscription model that offers it further apart gets a WARN on every offer, because the saga forgets an event
 *       it hasn't been offered for that long, and one that does not offer a refused delivery again gets only the first
 *       WARN.
 *       <p>
 *       Without quarantine, which is what {@link SagaRunnerConfig#disableQuarantine()} gives, the
 *       saga keeps the pre-0.34.0 behaviour and keeps refusing the event for as long as the model offers it again.</li>
 *   <li><strong>Timer path.</strong> A failing timeout is caught per instance, logged, and left due, so a later poll
 *       retries it. It does not propagate
 *       anywhere, so only the poller ever retries it, never a subscription redelivery. The catch takes anything the reaction throws, an {@link Error} from a class that will not load as
 *       much as a {@link RuntimeException}, so that one instance costs its own turn rather than the rest of the
 *       batch's. An {@link OutOfMemoryError} is the exception and abandons the poll, because it says nothing about the
 *       instance that happened to be running.
 *       <p>
 *       A poll fires at most {@link SagaRunnerConfig#timerBatchLimit()} instances, a hundred by default, earliest due
 *       first. A failed fire makes the timer due again one millisecond after the poll that tried it, so later polls
 *       try that timer after every instance that was due at that poll. When more than {@code timerBatchLimit}
 *       instances keep failing, for example because a downstream that every timer reaction calls is down, later polls
 *       work through them in order and the healthy instances due among them still fire. Each healthy instance waits
 *       longer the more failing instances are due ahead of it. A store whose
 *       {@link org.occurrent.dsl.saga.SagaStateStore#findWithDueTimers} ignores that order can fill every batch with
 *       the same failing instances instead.
 *       <p>
 *       A failed fire changes neither {@link org.occurrent.dsl.saga.SagaInstance#nextTimerAt()} nor
 *       {@code updatedAt}, so an instance whose timer keeps failing shows a due time well in the past. Find it with
 *       {@link org.occurrent.dsl.saga.SagaInstances#findByStatus} and the warning each failed fire logs.</li>
 * </ul>
 * Commands are dispatched before the save, and a lost compare-and-set retries the step, so a single input can
 * re-dispatch its whole command list several times (up to {@code maxCasAttempts}). Receivers must be idempotent and
 * tolerate that. See {@link SagaRunnerConfig} and {@link SagaConcurrencyException}.
 * <p>
 * Before it dispatches an input's commands, the runner asks the store whether it can write the instance with the input
 * applied, see {@link org.occurrent.dsl.saga.SagaStateStoreSkippedInputs#fits}. It asks on every compare-and-set
 * attempt. When the store can't take the write, such as {@code SpringMongoSagaStateStore} for an instance of more than
 * 16 MiB, that attempt dispatches nothing and the input fails with an {@link IllegalStateException}. An earlier attempt
 * can have dispatched its commands already and then lost its compare-and-set to another writer, and the exception
 * message says how many the attempts of this delivery of the event, or this poll of the timer, dispatched.
 * <p>
 * An event that fails this way fails like any other failing event, so with quarantine on the instance is quarantined
 * once the event's budget runs out. A timeout that fails this way never quarantines the instance. Its timer stays due,
 * the instance stays {@code ACTIVE}, and later polls try the timer again and log a WARN each time the store refuses it.
 * <p>
 * When the store can't write the failure record of an event either, it's written without its message, so the budget
 * still runs. It doesn't list the event as pending either, unless the event is at or below the highest version of its
 * stream that an instance stored before 0.35.0 had applied. A release takes such an event for one the instance applied
 * unless it's listed, and skips it. When even that doesn't fit, nothing is written, the event fails on every delivery,
 * the instance isn't quarantined on it while the store can't take that write, and an ERROR names the instance and the
 * event, at most once per quarantine budget for each event. With quarantine off, a pending listing the store can't take
 * isn't written, and an ERROR names the instance and the event, at most once every 5 minutes for each event.
 * <p>
 * An event that reaches an instance before the instance's start event is acknowledged and skipped for good, unless
 * {@link SagaRunnerConfig#withKeepEventsBeforeTheStart(boolean)} keeps it until the start event is applied, which is off
 * by default. An instance quarantined before it has started records such an event either way, and its release applies
 * the recorded events after the start event, in the order they arrived.
 * <p>
 * The rest of this section is for a saga that keeps them. A feed that reorders events can deliver an event before the
 * start event, and so can a retry, when a later event overtakes a start event that failed. The runner writes the event
 * under
 * {@link org.occurrent.dsl.saga.SagaStateStoreSkippedInputs#HOLD_ID} before the subscription moves past it. Once the
 * start event is applied, the runner applies every kept event, the events of each stream in stream version order. The
 * exception is an event of the start event's own stream with a lower version, which happened before the start. It is
 * removed without being applied, which logs a WARN, and one that arrives after the start is skipped. So when the source
 * parks one start event and a later one of the same stream starts the instance, the events kept between the two are
 * not applied. An event of another stream is applied,
 * since its order against the start event isn't known. When the subscription delivers the start event again, the runner applies
 * whatever the instance still keeps, so a crash between the start event and the kept events loses none of them. A later
 * event of the instance with a stream id and version does the same while the instance lists a kept event's stream
 * version as pending. So the kept events still apply when the subscription's source parks the start event and
 * acknowledges it once its retries run out. A kept event without a stream id and version leaves no pending version
 * behind, so for that one the instance waits on the start event being delivered again, or on a release. A kept event
 * whose reaction throws fails the delivery of the event that applies it, which the subscription then delivers again,
 * and the failure counts towards the instance's quarantine budget as the failure of any other event does. Until the
 * kept event applies or the instance is quarantined, each later event of the instance with a stream id and version is
 * applied and then fails its delivery the same way. A release applies what the instance kept right after it applies
 * the start event.
 * <p>
 * With quarantine or keeping on, the runner refuses a store that doesn't implement {@code SagaStateStoreSkippedInputs},
 * and one that can't write a record atomically, such as {@code SpringMongoSagaStateStore} on a standalone server.
 * Quarantine is on by default, and {@link SagaRunnerConfig#disableQuarantine()} turns it off. With both off it still
 * refuses a store that can't write a record atomically while it holds an event an instance held before its start event,
 * as data restored from a replica set can, since the store never applies it.
 *
 * @param <E> the domain event type
 * @param <C> the command type
 */
@NullMarked
public final class SagaRunner<E, C> {

    private static final Logger log = LoggerFactory.getLogger(SagaRunner.class);

    private final Subscribable subscriptionModel;
    private final CloudEventConverter<E> cloudEventConverter;
    private final Function<Filter, SubscriptionFilter> toSubscriptionFilter;
    private final @Nullable CompetingConsumerStrategy competingConsumerStrategy;

    private SagaRunner(Subscribable subscriptionModel, CloudEventConverter<E> cloudEventConverter, Function<Filter, SubscriptionFilter> toSubscriptionFilter,
                       @Nullable CompetingConsumerStrategy competingConsumerStrategy) {
        this.subscriptionModel = requireNonNull(subscriptionModel, "subscriptionModel cannot be null");
        this.cloudEventConverter = requireNonNull(cloudEventConverter, "cloudEventConverter cannot be null");
        this.toSubscriptionFilter = requireNonNull(toSubscriptionFilter, "toSubscriptionFilter cannot be null");
        this.competingConsumerStrategy = competingConsumerStrategy;
    }

    /** A runner whose subscription is capability-agnostic: it delivers both stream-written and DCB-appended events. */
    public static <E, C> SagaRunner<E, C> agnostic(Subscribable subscriptionModel, CloudEventConverter<E> cloudEventConverter) {
        return new SagaRunner<>(subscriptionModel, cloudEventConverter, AgnosticSubscriptionFilter::filter, null);
    }

    /** A runner whose subscription is scoped to the {@code STREAM} capability, excluding DCB-appended events. */
    public static <E, C> SagaRunner<E, C> stream(Subscribable subscriptionModel, CloudEventConverter<E> cloudEventConverter) {
        return new SagaRunner<>(subscriptionModel, cloudEventConverter, StreamSubscriptionFilter::filter, null);
    }

    /**
     * Returns a copy of this runner whose saga timer poller is coordinated by {@code strategy}. Only the instance that
     * currently holds the saga's timer lease polls the store for due timers, the others wake on their interval and do
     * nothing without querying it. Without a strategy (the default) every instance polls.
     * {@link SagaSubscription#close()} releases the lease once the running poll has ended, or after about 10 seconds if it
     * has not. The poller also goes on with the release of every instance that is releasing, so with a strategy only the
     * lease holder does that too. It does that on a thread of its own, so a release whose command doesn't return holds up
     * the saga's other releases, but not its timers.
     */
    public SagaRunner<E, C> competingConsumerStrategy(CompetingConsumerStrategy strategy) {
        return new SagaRunner<>(subscriptionModel, cloudEventConverter, toSubscriptionFilter,
                requireNonNull(strategy, "competingConsumerStrategy cannot be null"));
    }

    /** Runs {@code saga} with the default configuration, starting at the subscription model's default position. */
    public <S extends @Nullable Object> SagaSubscription run(String subscriptionId, Saga<E, S, C> saga,
                                                             SagaStateStore<S> stateStore, CommandDispatcher<C> commandDispatcher) {
        return run(subscriptionId, saga, stateStore, commandDispatcher, null, SagaRunnerConfig.defaults());
    }

    /** Runs {@code saga} with the default configuration, starting at {@code startAt} ({@code null} means the model's default). */
    public <S extends @Nullable Object> SagaSubscription run(String subscriptionId, Saga<E, S, C> saga,
                                                             SagaStateStore<S> stateStore, CommandDispatcher<C> commandDispatcher,
                                                             @Nullable StartAt startAt) {
        return run(subscriptionId, saga, stateStore, commandDispatcher, startAt, SagaRunnerConfig.defaults());
    }

    /**
     * Runs {@code saga}. It subscribes with the saga's {@link Saga#replacementFilter() replacementFilter} when it has
     * one and a filter derived from its handled event types otherwise, combined with the saga's
     * {@link Saga#narrowingFilter() narrowingFilter} when it has one, builds per-instance
     * state in {@code stateStore}, dispatches issued commands through {@code commandDispatcher}, and starts a timer
     * poller. If a {@link #competingConsumerStrategy(CompetingConsumerStrategy) competing-consumer strategy} was set on
     * this runner, only the instance holding the saga's timer lease polls the store, otherwise every instance polls.
     * The returned {@link SagaSubscription} is already started, and {@link SagaSubscription#close()} stops its poller and
     * then releases the lease.
     */
    public <S extends @Nullable Object> SagaSubscription run(String subscriptionId, Saga<E, S, C> saga,
                                                             SagaStateStore<S> stateStore, CommandDispatcher<C> commandDispatcher,
                                                             @Nullable StartAt startAt, SagaRunnerConfig config) {
        return run(subscriptionId, saga, stateStore, commandDispatcher, startAt, config, () -> true);
    }

    /**
     * Runs {@code saga}, firing its timers only while {@code timersEnabled} says to, on top of any competing-consumer
     * lease. Use it to keep a saga from issuing commands before the application is ready for it. Timers start firing on
     * their own once it returns {@code true}, so nothing has to be restarted.
     * <p>
     * The same gate holds back the poller's continuation of a release that failed on an input or was interrupted,
     * only because the poller is what continues it, and the first poll after it returns {@code true} goes on with the
     * release. The gate exists for timers, which fire on the clock and can decide against state the subscription
     * hasn't caught up to. A release applies only inputs the subscription has delivered and the instance recorded, in
     * order, so {@link SagaSubscription#release(String)} doesn't wait for it.
     */
    public <S extends @Nullable Object> SagaSubscription run(String subscriptionId, Saga<E, S, C> saga,
                                                             SagaStateStore<S> stateStore, CommandDispatcher<C> commandDispatcher,
                                                             @Nullable StartAt startAt, SagaRunnerConfig config, BooleanSupplier timersEnabled) {
        return run(subscriptionId, saga, stateStore, commandDispatcher, startAt, config, timersEnabled, true);
    }

    /**
     * Runs {@code saga}, waiting for its subscription to start only if {@code waitUntilStarted} says to.
     * <p>
     * Pass {@code false} to keep a catch-up replay off the startup path, which is what
     * {@code @Saga(startupMode = BACKGROUND)} does. The saga then folds its history while the caller carries on, and
     * a replay failure surfaces from the returned subscription rather than from here.
     * <p>
     * Gate {@code timersEnabled} on the same readiness when you do. Without waiting, this returns while the replay is
     * still folding, so an unguarded poller can fire a timer for an instance whose later events have not been applied
     * yet, and every lost compare-and-swap re-dispatches that reaction's whole command list. The gate holds back the
     * poller's continuation of a release too, as the overload without {@code waitUntilStarted} describes.
     */
    public <S extends @Nullable Object> SagaSubscription run(String subscriptionId, Saga<E, S, C> saga,
                                                             SagaStateStore<S> stateStore, CommandDispatcher<C> commandDispatcher,
                                                             @Nullable StartAt startAt, SagaRunnerConfig config,
                                                             BooleanSupplier timersEnabled, boolean waitUntilStarted) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(saga, "saga cannot be null");
        requireNonNull(stateStore, "stateStore cannot be null");
        requireNonNull(commandDispatcher, "commandDispatcher cannot be null");
        requireNonNull(config, "config cannot be null");
        requireNonNull(timersEnabled, "timersEnabled cannot be null");

        if (config.quarantineAfter().isPresent() || config.keepEventsBeforeTheStart()) {
            skippedInputsOrRefuse(subscriptionId, stateStore).requireAtomicTransitions();
        } else if (stateStore instanceof SagaStateStoreSkippedInputs skippedInputs) {
            refuseHeldEventsWithoutAtomicTransitions(subscriptionId, skippedInputs);
        }
        SubscriptionFilter filter = toSubscriptionFilter.apply(SagaFilters.filterFor(cloudEventConverter, saga));
        StartAt effectiveStartAt = startAt != null ? startAt : StartAt.subscriptionModelDefault();
        // Before the subscribe, since a catch-up tells the start point it began before it delivers anything
        SagaStartPoint startPoint = config.historyWithoutEffects() ? SagaStartPoint.open(subscriptionId, stateStore, subscriptionModel) : SagaStartPoint.alwaysLive(subscriptionId);
        SagaExecution<E, S, C> execution;
        Subscription subscription;
        try {
            execution = new SagaExecution<>(subscriptionId, saga, stateStore, commandDispatcher, cloudEventConverter, config, Instant::now, startPoint);
            Consumer<CloudEvent> action = execution::onCloudEvent;
            subscription = subscriptionModel.subscribe(subscriptionId, filter, effectiveStartAt, action);
        } catch (RuntimeException | Error e) {
            // A run that fails or is refused here would otherwise leave its start point hearing the catch-ups of the
            // saga that holds the id, or of the next one
            startPoint.stopListening(subscriptionModel);
            throw e;
        }
        // Deliberately above the lease registration and the pollers' executors below. A replay failure thrown here
        // aborts before any of them is allocated, so nothing leaks and the caller never receives a SagaSubscription it
        // would have to close. Skipping the wait skips that protection too, which is what timersEnabled is for.
        if (waitUntilStarted) {
            subscription.waitUntilStarted();
        }

        // Register the poller as a competing consumer under its own lease key, then poll only while this instance holds it
        // and timersEnabled says to. hasLock is an in-memory check the strategy's background refresh maintains, and
        // timersEnabled is expected to be similarly cheap, so a gated tick costs no store query either way.
        // Releases poll on a thread of their own, so a release whose command doesn't return holds up neither the timers
        // nor the go-live retry. The releases of one saga still go on one at a time, as its live deliveries do
        final @Nullable CompetingConsumerStrategy strategy = competingConsumerStrategy;
        final @Nullable String leaseKey;
        final @Nullable String holderId;
        final BooleanSupplier mayPoll;
        ScheduledExecutorService poller = Executors.newSingleThreadScheduledExecutor(daemonThreadFactory("occurrent-saga-timer-" + subscriptionId));
        ScheduledExecutorService releasePoller = Executors.newSingleThreadScheduledExecutor(daemonThreadFactory("occurrent-saga-release-" + subscriptionId));
        // The go-live write runs here rather than on the catch-up's thread, and close() lets it finish
        startPoint.goLiveOn(poller);
        if (strategy != null) {
            String key = timerLeaseKey(subscriptionId);
            String holder = UUID.randomUUID().toString();
            strategy.registerCompetingConsumer(key, holder);
            mayPoll = () -> timersEnabled.getAsBoolean() && strategy.hasLock(key, holder);
            leaseKey = key;
            holderId = holder;
        } else {
            leaseKey = null;
            holderId = null;
            mayPoll = timersEnabled;
        }
        Runnable pollTask = () -> {
            // Ungated, so a node that waits for the lease learns that another one recorded the saga live. Costs no store
            // query once live
            startPoint.pollLive();
            if (mayPoll.getAsBoolean()) {
                execution.pollTimers(poller::isShutdown);
            }
        };
        Runnable releaseTask = () -> {
            if (mayPoll.getAsBoolean()) {
                execution.pollReleases(releasePoller::isShutdown);
            }
        };

        long intervalMillis = config.timerPollInterval().toMillis();
        poller.scheduleWithFixedDelay(pollTask, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS);
        releasePoller.scheduleWithFixedDelay(releaseTask, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS);
        return new SagaSubscription(subscription, poller, releasePoller, SagaInstances.of(stateStore), strategy, leaseKey, holderId, execution::release, startPoint);
    }

    /**
     * The store as a {@link SagaStateStoreSkippedInputs}, which a saga with quarantine or keeping on needs, since that is
     * where a quarantined instance records the events it skips, and where an instance that has not started holds the
     * events it receives before its start event. Throws when the store does not implement it, because the saga would
     * acknowledge an event it never applies.
     */
    private static SagaStateStoreSkippedInputs skippedInputsOrRefuse(String subscriptionId, SagaStateStore<?> stateStore) {
        if (!(stateStore instanceof SagaStateStoreSkippedInputs skippedInputs)) {
            throw new IllegalStateException("Saga subscription '" + subscriptionId + "' has a state store " + stateStore.getClass().getName()
                                            + " that does not implement SagaStateStoreSkippedInputs, so an instance could neither hold an event that arrives before its start event, "
                                            + "nor record the inputs it skips while quarantined. Implement SagaStateStoreSkippedInputs on the store, as the in-memory and MongoDB stores do. "
                                            + "A decorator around such a store has to implement it too and pass each call on. "
                                            + "Or run the saga with both off, with SagaRunnerConfig.disableQuarantine() and without withKeepEventsBeforeTheStart(true).");
        }
        return skippedInputs;
    }

    /**
     * A store that cannot write atomically never applies an event an instance held before its start event, and the
     * event was acknowledged when its record was written. Such records come from a store that can, such as data restored
     * from a MongoDB replica set onto a standalone server, so with quarantine and keeping both off this throws while the
     * store holds one, because the saga would otherwise go on without the event.
     */
    private static void refuseHeldEventsWithoutAtomicTransitions(String subscriptionId, SagaStateStoreSkippedInputs skippedInputs) {
        try {
            skippedInputs.requireAtomicTransitions();
            return;
        } catch (IllegalStateException cannotWriteAtomically) {
            if (!skippedInputs.holdsEventsBeforeTheStart()) {
                return;
            }
        }
        throw new IllegalStateException("Saga subscription '" + subscriptionId + "' has a state store " + skippedInputs.getClass().getName()
                                        + " that cannot write atomically and holds events that instances held before their start event, which the store never applies. "
                                        + "The events came from a store that writes atomically, such as a MongoDB replica set, which acknowledged them already, so the instances would go on without them. "
                                        + "On MongoDB each one is a record with quarantineId \"held\" in <sagaCollection>_skipped_inputs, and its sagaId names the affected instance. "
                                        + "Move the data back to the replica set and let the affected instances apply their events there. "
                                        + "Or delete each affected instance by hand, together with its records with quarantineId \"held\" and their chunks in <sagaCollection>_skipped_input_chunks, which loses those events. "
                                        + "Restart only once no record with quarantineId \"held\" is left. "
                                        + "See https://github.com/johanhaleby/occurrent/blob/main/doc/runbooks/quarantined-saga-instance.md#preventing-the-next-one");
    }

    /**
     * The competing-consumer lease key the timer poller uses for {@code subscriptionId}. The {@code saga-timer:} prefix
     * keeps it separate from the event subscription's own lease, which uses the raw subscription id. Without the prefix
     * the two would share a key, and the poller would lose the lock on every instance and never run.
     */
    static String timerLeaseKey(String subscriptionId) {
        return "saga-timer:" + subscriptionId;
    }

    private static ThreadFactory daemonThreadFactory(String namePrefix) {
        AtomicInteger counter = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, namePrefix + "-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }
}

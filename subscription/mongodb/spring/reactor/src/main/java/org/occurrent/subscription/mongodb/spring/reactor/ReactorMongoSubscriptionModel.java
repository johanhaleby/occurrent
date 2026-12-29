/*
 * Copyright 2021 Johan Haleby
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

package org.occurrent.subscription.mongodb.spring.reactor;

import com.mongodb.MongoCommandException;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import com.mongodb.reactivestreams.client.ChangeStreamPublisher;
import io.cloudevents.CloudEvent;
import jakarta.annotation.PreDestroy;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionModelShutdownException;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.reactor.*;
import org.occurrent.subscription.api.reactor.internal.CancellableRegistration;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.api.reactor.internal.NativeRuns;
import org.occurrent.subscription.api.reactor.internal.ReadGates;
import org.occurrent.subscription.api.reactor.internal.RestartPositionStoringListener;
import org.occurrent.subscription.api.reactor.internal.RunBoundHistoryLossListener;
import org.occurrent.subscription.internal.AcknowledgedCheckpoint;
import org.occurrent.subscription.internal.AcknowledgedEvents;
import org.occurrent.subscription.internal.AcknowledgedEvidence;
import org.occurrent.subscription.internal.AcknowledgingSubscriptions;
import org.occurrent.subscription.internal.CheckpointCandidate;
import org.occurrent.subscription.internal.GoverningCheckpoint;
import org.occurrent.subscription.internal.NewerCheckpointRefusal;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCloudEventsToJsonDeserializer;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.subscription.mongodb.internal.MongoCommons.OpenedAt;
import org.occurrent.subscription.mongodb.internal.MongoCommons.RefusedResumeTokens;
import org.occurrent.subscription.mongodb.spring.internal.ApplyFilterToChangeStreamOptionsBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.UncategorizedMongoDbException;
import org.springframework.data.mongodb.core.ChangeStreamEvent;
import org.springframework.data.mongodb.core.ChangeStreamOptions;
import org.springframework.data.mongodb.core.ChangeStreamOptions.ChangeStreamOptionsBuilder;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import org.springframework.data.mongodb.core.aggregation.AggregationOperationContext;
import org.springframework.data.mongodb.core.aggregation.FieldLookupPolicy;
import org.springframework.data.mongodb.core.aggregation.TypeBasedAggregationOperationContext;
import org.springframework.data.mongodb.core.convert.MongoConverter;
import org.springframework.data.mongodb.core.convert.QueryMapper;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;
import reactor.util.retry.RetryBackoffSpec;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.occurrent.subscription.mongodb.internal.MongoCommons.cannotFindGlobalCheckpointErrorMessage;

/**
 * This is a subscription that uses project reactor and Spring to listen to changes from an event store.
 * This Subscription doesn't maintain the checkpoint, you need to store it yourself
 * (or use another pre-existing component in conjunction with this one) in order to continue the stream from where
 * it's left off on application restart/crash etc. It produces a {@link CloudEvent} implementation of type {@link CheckpointAwareCloudEvent}
 * that includes the checkpoint. Use {@link CheckpointAwareCloudEvent#getCheckpointOrThrowIAE(CloudEvent)}
 * to get the checkpoint.
 * <p>
 * A subscription with an id reads its change stream through the MongoDB driver's change stream cursor, one batch at a
 * time, and asks for the next batch once the action's {@code Mono} has completed for every event of the batch before.
 * While it waits for a batch, it looks every second at the resume token MongoDB sent with the last one. When the token
 * of another reply replaces it during the same wait, the batch it came with had no event for the subscription, so the
 * subscription's position moves to it. A pause or a restart then doesn't resume from a position the oplog has dropped
 * while the subscription was up to date. The model reports that position through
 * {@link QuietPositionReportingSubscriptions}.
 * <p>
 * The driver's reactive API doesn't hand out that token, so the model reads it from a private field of the driver.
 * When that doesn't work with the driver in use, the model logs a warning and reads the change stream through
 * {@link ReactiveMongoOperations#changeStream(String, ChangeStreamOptions, Class)} instead, reading ahead of the
 * action. Its position then stays at the last event it handled. The plain
 * {@link #subscribe(SubscriptionFilter, StartAt)} {@link Flux} always reads that way.
 * <p>
 * After a replica-set failover or a transient network error, the driver opens the change stream again by itself. After
 * any other error and, if configured to, lost change stream history, the model opens it again with a backoff, from the
 * position of the last change stream document the subscription has handled. See {@link ReactorMongoSubscriptionModelConfig}.
 * <p>
 * Also supports named, lifecycle-managed subscriptions, which is what makes it a {@link SubscriptionModel} ({@link Subscribable}
 * plus {@link SubscriptionModelLifeCycle}): pause, resume, and cancel an individual subscription by id, in addition to
 * the plain {@link #subscribe(SubscriptionFilter, StartAt)} {@link Flux} primitive.
 * <p>
 * A subscription started with {@link StartAt#now()} or the model default starts from the moment
 * {@code subscribe(String, ...)} is called, or, for the plain {@link Flux}, the moment it's subscribed to. That holds
 * when the model is stopped too, so a subscription registered then and started later also receives the events written
 * in between.
 * <p>
 * At that moment the model reads the newest cluster time the MongoDB driver has seen on this client. MongoDB gives
 * every write a cluster time later than any cluster time the writing client has sent it, and the driver sends the
 * newest one it has seen with every command. When the change stream opens, the model also asks MongoDB for its clock
 * with {@code hello} and works back to the start of the second the clock showed at the moment. It opens the change
 * stream just after the cluster time it read, or at the start of that second if that is earlier.
 * <p>
 * When the cluster time it read is at most 15 seconds older than the server's clock, every event written after the
 * moment through the same {@code MongoClient} is delivered, whatever the server's clock shows. So is every event
 * another client writes to a replica set, unless another member becomes primary in between. On a sharded cluster,
 * and after the primary changes, MongoDB can give another client's write a cluster time earlier than the one the
 * model read. That write is still delivered when its cluster time is no earlier than the start of the second the
 * server's clock showed.
 * <p>
 * The model starts from the server's clock alone when it can't read the driver's cluster time, when the driver has
 * seen none yet, and when it is more than 15 seconds older than the server's clock. The driver only learns a newer
 * cluster time when the client sends a command, so an idle client can know one that is minutes old. The start can then
 * be later than the moment, and the subscription skips the events written in between. That happens when the clock is
 * stepped forward between the moment and the reply, after a failover to a replica set member whose clock is ahead, and
 * when {@code hello} goes to a {@code mongos} whose clock is ahead of the shard that writes.
 * <p>
 * A new subscription can also receive events written up to 16 seconds before the moment, plus the time the reply to
 * {@code hello} took to reach the client. The events the same {@code MongoClient} wrote reach back at most a second,
 * plus that time.
 * <p>
 * A named subscription a reactor catch-up hands over, or that a {@code ReactorDurableSubscriptionModel} starts from a
 * checkpoint it stored, can start with the events the catch-up's reconciliation already delivered. The change stream
 * doesn't deliver those events again, and moves its position past each of them. Until it has passed them all, the
 * checkpoint of every other event, and every quiet position, still holds the ones left, in a field named
 * {@code occurrentAcknowledged} next to the resume token. The checkpoint {@link CheckpointAwareCloudEvent} gives your
 * action holds the resume token alone. Such a checkpoint stored for another event collection makes the subscribe fail
 * with {@link IllegalArgumentException}. An unnamed {@code Flux}, and a {@link StartAt} you pass yourself, start from
 * the resume token and ignore the events.
 * <p>
 * A subscription id subscribed again with another filter resumes from its stored position, so it misses the events
 * written before that position that only the new filter matches. When the new filter doesn't match the event of the
 * stored resume token, MongoDB refuses the token with error 280 and the change stream opens at the cluster time inside
 * it, so an event at that time the subscription already handled can come again. The stored events skip only copies of
 * events the subscription id already handled. To build the subscription again from the beginning, subscribe it under a new
 * subscription id.
 */
@NullMarked
public class ReactorMongoSubscriptionModel implements CheckpointAwareSubscriptionModel, SubscriptionModel, IntrospectableSubscriptions, QuietPositionReportingSubscriptions,
        HistoryLossReportingSubscriptions, RepositionableSubscriptions, CancellableRegistration, AcknowledgingSubscriptions, ReadGates, NativeRuns {
    private static final Logger log = LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
    // Above the 10 seconds between the no-op writes an idle replica set makes, so a client that is idle but has heard
    // from the server since the last one still starts from the cluster time it knows
    private static final Duration KNOWN_CLUSTER_TIME_MAX_AGE = Duration.ofSeconds(15);

    // How long the model waits for a batch before it looks at the token again. A getMore that finds nothing new waits up
    // to a second on the server by default, so a quiet change stream gets a new token about as often.
    private static final Duration QUIET_POSITION_CHECK_INTERVAL = Duration.ofSeconds(1);

    // The longest the start of a run waits to hear whether it can resume before the cursor reads anyway
    private static final Duration RESUME_PROBE_TIMEOUT = Duration.ofSeconds(5);

    // A new daemon thread for each dynamic position asked, so a function that blocks holds up no other, however many
    // block. A shared pool such as boundedElastic would queue later answers behind them once its cap is reached. A
    // subscribe has at most one such call at a time, see startPositionCalls, and an id at most
    // START_POSITION_CALLS_PER_ID, see outstandingStartPositionCalls.
    private static final Scheduler DYNAMIC_START_POSITIONS = Schedulers.fromExecutor(task -> {
        Thread thread = new Thread(task, "occurrent-reactor-mongodb-dynamic-start-position");
        thread.setDaemon(true);
        thread.start();
    });

    // How often a run that waits for an earlier call of its subscription's start position logs that it still waits
    private static final Duration STILL_WAITING_FOR_AN_EARLIER_START_POSITION_CALL_EVERY = Duration.ofSeconds(10);

    private static final int START_POSITION_CALLS_PER_ID = 2;

    private final ReactiveMongoOperations mongo;
    private final KnownClusterTime knownClusterTime;
    private final LongSupplier nanoTime;
    private final String eventCollection;
    private final TimeRepresentation timeRepresentation;
    private final ReactorMongoSubscriptionModelConfig config;
    private final ConcurrentMap<String, InternalSubscription> runningSubscriptions = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, InternalSubscription> pausedSubscriptions = new ConcurrentHashMap<>();
    // Completes once every run started so far for the id has ended, kept until then, so the next run for the id waits for all of them
    private final ConcurrentMap<String, Mono<Void>> runsEnded = new ConcurrentHashMap<>();
    // The call of each subscribe's dynamic start position that has not returned yet, by InternalSubscription.subscribe.
    // Ending a run cannot stop a function that blocks and ignores interruption, so a later run of the same subscribe
    // waits for that call to return instead of asking the function again on another thread, see askOnItsOwnThread. A
    // cancel removes the entry of the subscribe it ends, and a subscribe of the id after it asks its own function at once.
    private final ConcurrentMap<Object, Sinks.Empty<Void>> startPositionCalls = new ConcurrentHashMap<>();
    // How many calls of each id's dynamic start position have not returned, counting those of a subscribe a cancel
    // ended. A call starts only while fewer than START_POSITION_CALLS_PER_ID are outstanding, so with a function that
    // blocks for good and ignores interruption an id has at most one stuck thread beside the call of the subscribe that
    // runs.
    private final ConcurrentMap<String, Integer> outstandingStartPositionCalls = new ConcurrentHashMap<>();
    private final List<QuietPositionListener> quietPositionListeners = new CopyOnWriteArrayList<>();
    private final List<HistoryLossListener> historyLossListeners = new CopyOnWriteArrayList<>();
    private final List<ReadGate> readGates = new CopyOnWriteArrayList<>();
    private final AtomicBoolean readsQuietPositions;

    private volatile boolean shutdown = false;
    private volatile boolean running = true;

    /**
     * Create a reactive subscription using Spring
     *
     * @param mongo              The {@link ReactiveMongoOperations} instance to use when reading events from the event store
     * @param eventCollection    The collection that contains the events
     * @param timeRepresentation How time is represented in the database, must be the same as what's specified for the EventStore that stores the events.
     */
    public ReactorMongoSubscriptionModel(ReactiveMongoOperations mongo, String eventCollection, TimeRepresentation timeRepresentation) {
        this(mongo, eventCollection, timeRepresentation, ReactorMongoSubscriptionModelConfig.withConfig());
    }

    /**
     * Create a reactive subscription using Spring
     *
     * @param mongo              The {@link ReactiveMongoOperations} instance to use when reading events from the event store
     * @param eventCollection    The collection that contains the events
     * @param timeRepresentation How time is represented in the database, must be the same as what's specified for the EventStore that stores the events.
     * @param config             Configure how the subscription model should behave, for example retry backoff and how to handle change stream history lost errors.
     */
    public ReactorMongoSubscriptionModel(ReactiveMongoOperations mongo, String eventCollection, TimeRepresentation timeRepresentation, ReactorMongoSubscriptionModelConfig config) {
        this(mongo, eventCollection, timeRepresentation, config, System::nanoTime);
    }

    // nanoTime stands in for System.nanoTime(), so a test can act at the moment the model notes the present
    ReactorMongoSubscriptionModel(ReactiveMongoOperations mongo, String eventCollection, TimeRepresentation timeRepresentation, ReactorMongoSubscriptionModelConfig config, LongSupplier nanoTime) {
        this.mongo = requireNonNull(mongo, ReactiveMongoOperations.class.getSimpleName() + " cannot be null");
        this.eventCollection = requireNonNull(eventCollection, "Event collection cannot be null");
        this.timeRepresentation = requireNonNull(timeRepresentation, "Time representation cannot be null");
        this.config = requireNonNull(config, ReactorMongoSubscriptionModelConfig.class.getSimpleName() + " cannot be null");
        this.nanoTime = requireNonNull(nanoTime, "nanoTime cannot be null");
        this.knownClusterTime = KnownClusterTime.of(mongo);
        String unavailableBecause = driverCursorUnavailableBecause();
        this.readsQuietPositions = new AtomicBoolean(unavailableBecause == null);
        if (unavailableBecause != null) {
            warnThatQuietPositionsAreNotRead(unavailableBecause);
        }
    }

    // Loading the class fails when the driver lacks a class it uses
    private static @Nullable String driverCursorUnavailableBecause() {
        try {
            return DriverChangeStreamCursor.unavailableBecause();
        } catch (LinkageError e) {
            return e.toString();
        }
    }

    private static void warnThatQuietPositionsAreNotRead(String reason) {
        log.warn("{} can't read the resume token MongoDB sends with a batch from this MongoDB driver ({}), so it reads change streams through Spring's changeStream instead. A subscription that matches no event for a while keeps the position of the last event it handled, which the oplog can drop.",
                ReactorMongoSubscriptionModel.class.getSimpleName(), reason);
    }

    // Whether subscriptions with an id read through the driver's cursor and move a quiet position
    boolean readsQuietPositions() {
        return readsQuietPositions.get();
    }

    /**
     * Subscribes from {@code startAt}. When the oplog no longer reaches back to where the {@code Flux} reads from, and
     * {@code restartSubscriptionsOnChangeStreamHistoryLost} is {@code true}, the {@code Flux} restarts from the current
     * time and skips the events in between. When it is {@code false}, the {@code Flux} fails with
     * {@link HistoryLostException}, whose {@link HistoryLostException#lostFrom()} is the position of the last document
     * read, or the position the {@code Flux} opened at when it has read none. When the model knows no position to name,
     * the {@code Flux} fails with what MongoDB raised.
     * <p>
     * The function of a dynamic {@code startAt} runs on a thread of this model's own each time the {@code Flux} opens a
     * change stream, so it doesn't see the thread-locals of the thread that subscribes, such as the MDC.
     */
    @Override
    public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
        return subscribe(filter, startAt, false);
    }

    /**
     * Does what {@link #subscribe(SubscriptionFilter, StartAt)} does, except when the oplog no longer reaches back to
     * the position {@code startAt} holds before the {@code Flux} has read a change stream document. The {@code Flux}
     * then fails with {@link HistoryLostException}, whatever {@code restartSubscriptionsOnChangeStreamHistoryLost} is
     * configured to. Each time the change stream opens before that document is read, the position it opens from is
     * the one checked, so a dynamic {@code startAt} that answers another position is checked against that one. A
     * start at the present, such as {@link StartAt#now()} or the model default, names no position and is handled as
     * {@code subscribe} handles it, also when the {@code Flux} opens again from where it started.
     */
    @Override
    public Flux<CloudEvent> subscribeFailingIfStartLost(@Nullable SubscriptionFilter filter, StartAt startAt) {
        return subscribe(filter, startAt, true);
    }

    /**
     * Does what {@link #subscribe(SubscriptionFilter, StartAt)} does, except when the oplog no longer reaches back to
     * where the {@code Flux} reads from, as it opens or after it has read change stream documents. The {@code Flux} then
     * fails with {@link HistoryLostException}, whatever {@code restartSubscriptionsOnChangeStreamHistoryLost} is
     * configured to, and its {@link HistoryLostException#lostFrom()} is the position of the last document read, or the
     * position the {@code Flux} opened at when it has read none.
     */
    @Override
    public Flux<CloudEvent> subscribeFailingOnHistoryLoss(@Nullable SubscriptionFilter filter, StartAt startAt) {
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        return Flux.defer(() -> {
            MongoCommons.refuseCatchupPosition(startAt);
            AtomicBoolean opened = new AtomicBoolean();
            AtomicReference<StartAt> currentStartAt = new AtomicReference<>(MongoCommons.refusingCatchupPositionUntilOpened(startAt, null, opened::get));
            AtomicReference<Present> presentAt = new AtomicReference<>(presentNow());
            AtomicReference<@Nullable OpenedAt> openedAt = new AtomicReference<>();
            Opening opening = new Opening();
            return changeStream(null, null, filter, currentStartAt, presentAt, new AtomicReference<>(), new RefusedResumeTokens(), Runnable::run, currentStartAt::compareAndSet, openedAt::set, readPosition -> {
                opened.set(true);
                currentStartAt.set(readPosition);
            }, () -> {
            }, opening, RestartStore.NONE).retryWhen(unboundedBackoff().filter(throwable -> !opening.lostItsHistory(throwable) && shouldRestart(null, throwable, () -> {
            }, opening))).onErrorMap(opening::lostItsHistory, throwable -> historyLostOrItself(throwable, currentStartAt.get(), openedAt.get()))
                    .onErrorMap(StartPositionRefused.class, refused -> refused.refusal);
        });
    }

    private Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAtWithEvidence, boolean failIfStartLost) {
        requireNonNull(startAtWithEvidence, StartAt.class.getSimpleName() + " cannot be null");
        // A Flux delivers whatever the change stream has from the native position, see ADR 192
        StartAt startAt = GoverningCheckpoint.decode(startAtWithEvidence, "").startAt();
        // currentStartAt tracks the last change-stream document read (even if it produced no delivered
        // CloudEvent), so a resubscribe from retryWhen resumes gap-free. Safe here since the caller consumes
        // the Flux directly. The named-subscription paths below advance only on action completion.
        // Flux.defer gives each subscriber its own tracked position.
        return Flux.defer(() -> {
            // Thrown in here, so the subscriber gets it as the Flux's error
            MongoCommons.refuseCatchupPosition(startAt);
            AtomicBoolean opened = new AtomicBoolean();
            StartAt subscribedAt = MongoCommons.refusingCatchupPositionUntilOpened(startAt, null, opened::get);
            AtomicReference<StartAt> currentStartAt = new AtomicReference<>(subscribedAt);
            AtomicReference<Present> presentAt = new AtomicReference<>(presentNow());
            AtomicReference<@Nullable OpenedAt> openedAt = new AtomicReference<>();
            Opening opening = new Opening();
            // Judged on the position the failing opening started from, until a document is read. A later loss is handled
            // as subscribe handles it
            Predicate<Throwable> startLost = throwable -> failIfStartLost && opening.lostItsHistory(throwable) && !opened.get() && opening.openedFrom() != null;
            return changeStream(null, null, filter, currentStartAt, presentAt, new AtomicReference<>(), new RefusedResumeTokens(), Runnable::run, currentStartAt::compareAndSet, openedAt::set, readPosition -> {
                opened.set(true);
                currentStartAt.set(readPosition);
            }, () -> {
            }, opening, RestartStore.NONE).retryWhen(unboundedBackoff().filter(throwable -> !startLost.test(throwable) && shouldRestart(null, throwable, () -> {
                // Set before currentStartAt, so an opening that reads StartAt.now() also reads this moment
                presentAt.set(presentNow());
                currentStartAt.set(StartAt.now());
            }, opening))).onErrorMap(opening::lostItsHistory, throwable -> startLost.test(throwable) ? new HistoryLostException(requireNonNull(opening.openedFrom()), throwable)
                            : historyLostOrItself(throwable, currentStartAt.get(), openedAt.get()))
                    .onErrorMap(StartPositionRefused.class, refused -> refused.refusal);
        });
    }

    /**
     * Subscribes {@code subscriptionId} from {@code startAt}. Its {@link Subscription#waitUntilStarted()} completes
     * once the change stream has opened. For a checkpoint of the past it also waits for
     * {@link #canResumeFrom(Checkpoint)} to answer {@code true}.
     * <p>
     * Only the first start after a subscribe or a resume asks, and a change stream the subscription reopens after that
     * start doesn't. A failed ask, and an open that fails for any reason except lost history, count as a start too. When
     * the driver's cursor can't be read, the model doesn't ask.
     * <p>
     * When the answer is {@code false}, the wait stays open until the change stream fails because the history is lost. A
     * history loss listener that takes the subscription over then completes the wait, and so does the restart from now
     * when {@code restartSubscriptionsOnChangeStreamHistoryLost} is {@code true}.
     * <p>
     * When the oplog no longer reaches back to the subscription's position, no history loss listener takes it over and
     * {@code restartSubscriptionsOnChangeStreamHistoryLost} is {@code false}, the subscription ends and frees its id.
     * Its {@link Subscription#waitUntilStarted()} then fails with {@link HistoryLostException}, also when it had
     * already started, and {@link HistoryLostException#lostFrom()} is the position the subscription had reached. A
     * subscription that was paused or cancelled before the loss ended it doesn't fail this way.
     * <p>
     * The function of a dynamic {@code startAt} runs on a thread of this model's own, and this method returns before the
     * function answers, so a function that blocks holds up neither the caller nor the model's other subscriptions.
     * {@link Subscription#waitUntilStarted()} completes once the change stream has opened at the position it answered.
     * The function doesn't see the caller's thread-locals, such as the MDC.
     */
    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
        return requireNonNull(subscribe(subscriptionId, filter, startAt, action, () -> false));
    }

    /**
     * Internal, not part of the public API, see {@link CancellableRegistration#standsInForSubscribe(Object)}. Answers
     * {@code true} only for this instance of this exact class, not for a subclass or a proxy.
     */
    @Override
    public boolean standsInForSubscribe(Object asSeenByCaller) {
        return asSeenByCaller == this && getClass() == ReactorMongoSubscriptionModel.class;
    }

    /**
     * Internal, not part of the public API, see {@link AcknowledgingSubscriptions#acknowledgesFor(Object)}. Answers
     * {@code true} only for this instance of this exact class, not for a subclass or a proxy.
     */
    @Override
    public boolean acknowledgesFor(Object asSeenByCaller) {
        return asSeenByCaller == this && getClass() == ReactorMongoSubscriptionModel.class;
    }

    /**
     * Internal, not part of the public API, see {@link AcknowledgingSubscriptions#acknowledgementScope(String, String)}.
     * The feed is the event collection.
     */
    @Override
    public AcknowledgedEvidence.Scope acknowledgementScope(String subscriptionId, String route) {
        return new AcknowledgedEvidence.Scope(subscriptionId, route, eventCollection);
    }

    // The events the evidence decoded holds for subscriptionId on this model, or null when it holds none. Evidence for
    // another subscription id, or that can't be read, is ignored with a warning, since resuming from the native position
    // without it delivers again at most what it acknowledged. Evidence for another feed refuses the start, since the
    // position may not mean the same there. The filter isn't compared, since a key suppresses only the copy of an event
    // this subscription id already handled, whatever the filter, see ADR 192.
    private @Nullable AcknowledgedEvents acknowledgedFor(String subscriptionId, GoverningCheckpoint.Decoded decoded) {
        if (decoded.unreadableEvidence()) {
            log.warn("Subscription {} starts without the acknowledged events stored with its checkpoint, since they can't be read. A live copy of an event its catch-up delivered before it stored the checkpoint can be delivered again.", subscriptionId);
        }
        @Nullable AcknowledgedEvidence evidence = decoded.evidence();
        if (evidence == null || evidence.isEmpty()) {
            return null;
        }
        if (!evidence.scope().subscriptionId().equals(subscriptionId)) {
            log.warn("Subscription {} starts without the acknowledged events stored with its checkpoint, since they were stored for subscription {}. A live copy of one of them can be delivered again.", subscriptionId, evidence.scope().subscriptionId());
            return null;
        }
        if (evidence.scope().feedDiffers(acknowledgementScope(subscriptionId, evidence.scope().route()))) {
            throw new IllegalArgumentException("Subscription " + subscriptionId + " cannot start from its stored checkpoint, since the checkpoint was stored for the change stream of collection "
                    + evidence.scope().feed() + ", not " + eventCollection + ". Cancel the subscription and subscribe it again from a position it is safe to start from, such as the beginning.");
        }
        return AcknowledgedEvents.of(evidence);
    }

    /**
     * Internal, not part of the public API, see {@link CancellableRegistration#subscribe(String, SubscriptionFilter, StartAt, Function, BooleanSupplier)}.
     */
    @Override
    public @Nullable Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action,
                                            BooleanSupplier cancelled) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(action, "Action cannot be null");
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        requireNonNull(cancelled, "cancelled cannot be null");
        // Opens at the native position. The events acknowledged with it count only when a durable subscription read it
        // from its storage, or a catch-up handed it over, for this subscription and feed, see ADR 192
        GoverningCheckpoint.Decoded decoded = GoverningCheckpoint.decode(startAt, subscriptionId);
        @Nullable AcknowledgedEvents acknowledged = acknowledgedFor(subscriptionId, decoded);
        startAt = decoded.startAt();

        // Checked first, so a cancelled registration, a duplicate id and a shut-down model answer as they would before a
        // filter or a start position this model can't apply, unless another thread changes them meanwhile. Checked
        // again under the monitor below
        if (cancelledOrRefused(subscriptionId, cancelled)) {
            return null;
        }
        // Validates the filter now, so an unsupported one is refused to the caller instead of failing later inside the
        // deferred change stream pipeline, where nobody is listening and the retry above it would re-throw it forever.
        // NativeMongoSubscriptionModel does the same. The plain Flux subscribe(filter, startAt) stays lazy on purpose,
        // since a cold publisher delivers its failure to the subscriber. Without the monitor, since a filter stage can be
        // the caller's own Bson
        ApplyFilterToChangeStreamOptionsBuilder.applyFilter(timeRepresentation, filter, ChangeStreamOptions.builder());
        // And the start position, for the same reason. A checkpoint this model cannot parse would fail
        // inside the run, where shouldRestart sends it round the unbounded retry forever, so waitUntilStarted() never
        // answers and isRunning(id) keeps saying yes. A dynamic position is a no-op in there, for a reason
        // checkStartPosition documents. Without the monitor, since both call the checkpoint's own asString()
        MongoCommons.checkStartPosition(startAt, new SubscriptionModelContext(ReactorMongoSubscriptionModel.class));
        MongoCommons.refuseCatchupPosition(startAt);

        RunStart runStart;
        synchronized (this) {
            // Under the monitor that cancelSubscription(..) takes, so a cancel either finds the subscription or keeps it
            // from being registered
            if (cancelledOrRefused(subscriptionId, cancelled)) {
                return null;
            }
            AtomicBoolean opened = new AtomicBoolean();
            StartAt subscribedAt = MongoCommons.refusingCatchupPositionUntilOpened(startAt, subscriptionId, opened::get);
            InternalSubscription internalSubscription = new InternalSubscription(subscriptionId, filter, new AtomicReference<>(subscribedAt), new AtomicReference<>(presentNow()), opened, new RefusedResumeTokens(), new Object(), action);
            internalSubscription.acknowledged.set(acknowledged);
            if (!running) {
                // Model stopped: don't start it, so waitUntilStarted() doesn't complete for a subscription that won't
                // deliver anything until start(true) or resumeSubscription actually starts it.
                pausedSubscriptions.put(subscriptionId, internalSubscription);
                return new ReactorMongoSubscription(subscriptionId, Mono.never());
            }
            runStart = startRun(internalSubscription);
        }
        return launch(runStart);
    }

    // True for a registration that was cancelled, which registers nothing. A shut-down model throws instead, see
    // CancellableRegistration
    private boolean cancelledOrRefused(String subscriptionId, BooleanSupplier cancelled) {
        if (cancelled.getAsBoolean()) {
            if (shutdown) {
                throw new SubscriptionModelShutdownException();
            }
            return true;
        }
        if (runningSubscriptions.containsKey(subscriptionId) || pausedSubscriptions.containsKey(subscriptionId)) {
            throw new DuplicateSubscriptionIdException(subscriptionId);
        }
        if (shutdown) {
            throw new SubscriptionModelShutdownException();
        }
        return false;
    }

    // Holds the monitor. Registers the subscription as running before the run is subscribed to, so a run that fails
    // straight away removes an entry that is there.
    private RunStart startRun(InternalSubscription internalSubscription) {
        String subscriptionId = internalSubscription.subscriptionId;
        Run run = new Run();
        internalSubscription.run = run;
        internalSubscription.latestRun = run;
        runningSubscriptions.put(subscriptionId, internalSubscription);
        // Covers every earlier run, and not only the last one, since a cancel can end a run that is still waiting for
        // the one before it
        Mono<Void> earlierRunsEnded = runsEnded.get(subscriptionId);
        Mono<Void> allRunsEnded = Mono.when(earlierRunsEnded == null ? Mono.empty() : earlierRunsEnded, run.ended()).cache();
        runsEnded.put(subscriptionId, allRunsEnded);
        allRunsEnded.doOnTerminate(() -> runsEnded.remove(subscriptionId, allRunsEnded)).subscribe();
        // An earlier run ends on the thread that closes it or ends its last step, such as a pause, a cancel or the
        // failure of a run, which fails its handle after it closed it. The next run reads on another thread, so that call
        // isn't held up by the caller's code or made to wait for it. A dynamic position is asked on a thread of its own
        // either way, see answerOf.
        return new RunStart(internalSubscription, run, earlierRunsEnded == null ? Mono.empty() : earlierRunsEnded.publishOn(Schedulers.boundedElastic()));
    }

    // Runs without the monitor, since subscribing a first run can call the caller's code, such as a read gate or a filter
    private Subscription launch(RunStart runStart) {
        InternalSubscription internalSubscription = runStart.internalSubscription();
        Run run = runStart.run();
        // The run reads nothing until every earlier run for the id has ended, so its steps never overlap one of theirs,
        // and until every read gate lets it, such as a catch-up's call of the action that a pause interrupted
        Disposable reads = runStart.earlierRunsEnded()
                .then(Mono.defer(() -> readGatesOpen(internalSubscription.subscriptionId)))
                .thenMany(Flux.defer(() -> reads(internalSubscription, run)))
                .subscribe(__ -> {
                        }, throwable -> runEnded(internalSubscription, run, throwable),
                        () -> runEnded(internalSubscription, run, new IllegalStateException("The change stream of subscription " + internalSubscription.subscriptionId + " completed")));
        run.readWith(reads);
        return new ReactorMongoSubscription(internalSubscription.subscriptionId, run.started());
    }

    // A gate that waited opens on the thread that ended what it waited for, such as a call of the caller's action, so
    // the run then reads on another thread, as it does after an earlier run ended. Gates that are open at once leave the
    // run on the thread that started it.
    private Mono<Void> readGatesOpen(String subscriptionId) {
        if (readGates.isEmpty()) {
            return Mono.empty();
        }
        Mono<Void> gates = Flux.fromIterable(readGates)
                .concatMap(gate -> requireNonNull(gate.beforeReading(subscriptionId), "A read gate returned null instead of a Mono"))
                .then();
        return Mono.create(sink -> {
            Thread subscribing = Thread.currentThread();
            AtomicBoolean inSubscribe = new AtomicBoolean(true);
            Consumer<Runnable> onTheRightThread = signal -> {
                if (inSubscribe.get() && Thread.currentThread() == subscribing) {
                    signal.run();
                } else {
                    Schedulers.boundedElastic().schedule(signal);
                }
            };
            Disposable.Swap waiting = Disposables.swap();
            sink.onCancel(waiting);
            waiting.update(gates.subscribe(null, throwable -> onTheRightThread.accept(() -> sink.error(throwable)),
                    () -> onTheRightThread.accept(sink::success)));
            inSubscribe.set(false);
        });
    }

    /**
     * Internal, not part of the public API, see {@link ReadGates}.
     */
    @Override
    public void addReadGate(ReadGate gate) {
        readGates.add(requireNonNull(gate, ReadGate.class.getSimpleName() + " cannot be null"));
    }

    /**
     * Internal, not part of the public API, see {@link ReadGates}.
     */
    @Override
    public void removeReadGate(ReadGate gate) {
        readGates.remove(gate);
    }

    private void runEnded(InternalSubscription internalSubscription, Run run, Throwable throwable) {
        String subscriptionId = internalSubscription.subscriptionId;
        // Closed before the log, so a pause or a cancel that comes after the failure doesn't take its start over
        boolean closedHere = run.close();
        log.error("Subscription {} terminated with an unrecoverable error", subscriptionId, throwable);
        // A dead subscription must not count as running, or isRunning(id) would lie and the id couldn't be reused
        // without an explicit cancelSubscription(). Only while this run is still the subscription's, since a pause
        // and a resume, or a cancel and a new subscription with the same id, start a newer run. Without the monitor,
        // since a caller can hold it while it waits for the failure published below.
        runningSubscriptions.computeIfPresent(subscriptionId, (id, current) -> current.run == run ? null : current);
        // After the id is free, so a caller that reacts to the failure can subscribe with it again. Keeps
        // waitUntilStarted() from hanging forever, and a lost history fails it even after the subscription started. Not
        // for a run a pause closed first, since a resume starts the subscription again with a run of its own, or a cancel
        // or a shutdown, which fails it itself
        if (closedHere) {
            run.endedOn(throwable);
        }
    }

    private Flux<Void> reads(InternalSubscription internalSubscription, Run run) {
        AtomicReference<StartAt> currentStartAt = internalSubscription.currentStartAt;
        // The run's, shared by its retries, so the retry below tells what its change stream's own cursor raised
        Opening opening = new Opening();
        return Flux.defer(() -> readsQuietPositions.get() ? readsWithQuietPositions(internalSubscription, run, opening) : readsAhead(internalSubscription, run, opening))
                // A run a listener took over is closed by then, so the retry the filter asks for never reads again. A
                // NewerCheckpointRefusal ends the run before a listener or shouldRestart is asked, since reading again
                // would only make the refused save again
                .retryWhen(unboundedBackoff().filter(throwable -> !NewerCheckpointRefusal.isIn(throwable) && (takenOverAfterHistoryLoss(internalSubscription, run, throwable, opening) || shouldRestart(internalSubscription.subscriptionId, throwable, () -> {
                    // Set before currentStartAt, so an opening that reads StartAt.now() also reads this moment
                    internalSubscription.presentAt.set(presentNow());
                    StartAt restartedAt = StartAt.now();
                    internalSubscription.restartPendingAt.set(restartedAt);
                    run.move(currentStartAt, restartedAt);
                    // The present is past every event acknowledged at the position left behind
                    internalSubscription.acknowledged.set(null);
                    // Started once the restart is decided, as with a listener's take-over, so a present the restart can't
                    // read ends the run without failing the wait. After presentAt, so what a caller writes once the wait
                    // completes is past it
                    run.markStarted();
                }, opening))))
                .onErrorMap(opening::lostItsHistory, throwable -> historyLostOrItself(throwable, currentStartAt.get(), run.openedAt()))
                .onErrorMap(StartPositionRefused.class, refused -> refused.refusal);
    }

    // Null lostFrom only for a stream that never opened at a position, which has none to name, so the cause stays as it is
    private static Throwable historyLostOrItself(Throwable throwable, StartAt readTo, @Nullable OpenedAt openedAt) {
        Checkpoint lostFrom = MongoCommons.lostFrom(readTo, openedAt);
        return lostFrom == null ? throwable : new HistoryLostException(lostFrom, throwable);
    }

    // How subscriptions with an id read before the model read the driver's cursor
    private Flux<Void> readsAhead(InternalSubscription internalSubscription, Run run, Opening opening) {
        AtomicReference<StartAt> currentStartAt = internalSubscription.currentStartAt;
        // concatMap can buffer several documents ahead of a slow action, so the position moves only once the action's
        // Mono has completed, and a pause, a cancel or a restart delivers again at most the event in hand
        return changeStream(internalSubscription.subscriptionId, internalSubscription.subscribe, internalSubscription.filter, currentStartAt, internalSubscription.presentAt, internalSubscription.recordedUntilRead, internalSubscription.refusedResumeTokens, run::whileOpen, (expected, pinned) -> run.compareAndMove(currentStartAt, expected, pinned), run::openedAt, __ -> internalSubscription.changeStreamOpened(run), run::markStarted, opening,
                        restartPositionStore(internalSubscription, run))
                .concatMap(cloudEvent -> run.step(() -> deliver(internalSubscription, run, cloudEvent)));
    }

    private Flux<Void> readsWithQuietPositions(InternalSubscription internalSubscription, Run run, Opening opening) {
        AtomicReference<StartAt> currentStartAt = internalSubscription.currentStartAt;
        AtomicBoolean openedAtThePresent = new AtomicBoolean();
        return openingPosition(internalSubscription.subscriptionId, internalSubscription.subscribe, currentStartAt, internalSubscription.presentAt, internalSubscription.refusedResumeTokens, (expected, pinned) -> run.compareAndMove(currentStartAt, expected, pinned), (openedAt, atThePresent) -> {
                    run.openedAt(openedAt);
                    opening.opened(openedAt);
                    openedAtThePresent.set(atThePresent);
                }, restartPositionStore(internalSubscription, run))
                .flatMapMany(position -> {
                    boolean asks = asksWhetherItCanResume(run, position, openedAtThePresent.get());
                    return Flux.usingWhen(
                            cursorAt(position, internalSubscription.filter, opening).doOnNext(__ -> internalSubscription.changeStreamOpened(run))
                                    .doOnSubscribe(__ -> {
                                        if (!asks) {
                                            run.markStarted();
                                        }
                                    })
                                    .doOnError(throwable -> {
                                        if (asks && !MongoCommons.isChangeStreamHistoryLost(throwable)) {
                                            run.markStarted();
                                        }
                                    }),
                            cursor -> (asks ? startedIfItCanResume(run, position) : Mono.<Void>empty())
                                    .thenMany(Mono.defer(() -> nextBatch(internalSubscription, run, cursor, opening)).repeat()),
                            cursor -> Mono.fromRunnable(cursor::close));
                })
                .doOnError(throwable -> opening.boundTrackedPosition(throwable, (expected, bounded) -> run.compareAndMove(currentStartAt, expected, bounded)))
                .onErrorMap(throwable -> opening.refusedResumeTokenOrItself(internalSubscription.subscriptionId, throwable, internalSubscription.refusedResumeTokens))
                .onErrorResume(DriverChangeStreamCursor.Unavailable.class, unavailable -> {
                    if (readsQuietPositions.compareAndSet(true, false)) {
                        warnThatQuietPositionsAreNotRead(unavailable.getMessage());
                    }
                    return readsAhead(internalSubscription, run, opening);
                });
    }

    // The aggregate opens with no batch, so a position whose history is gone fails only the first getMore, which the
    // driver hands back only with an event. So a run that hasn't started asks MongoDB once it opens at a change stream
    // position of the past. Any other open starts the run as the cursor is subscribed to, and a catch-up position is
    // refused before it gets here until a change stream has opened
    private static boolean asksWhetherItCanResume(Run run, StartAt position, boolean atThePresent) {
        return !atThePresent && position instanceof StartAt.StartAtCheckpoint && !MongoCommons.isCatchupPosition(position) && !run.markedStarted();
    }

    // For a lost history the start waits for the failing getMore. An ask that fails or times out, like an open that
    // fails for another reason, counts the run as started. The timeout is needed because canResumeFrom asks again
    // for as long as the failure is transient, and nothing is read while it does
    private Mono<Void> startedIfItCanResume(Run run, StartAt position) {
        return canResumeFrom(((StartAt.StartAtCheckpoint) position).checkpoint)
                .timeout(RESUME_PROBE_TIMEOUT)
                .onErrorReturn(true)
                .doOnNext(canResume -> {
                    if (canResume) {
                        run.markStarted();
                    }
                })
                .then();
    }

    // Getting the collection is part of opening the change stream, so what it throws counts as raised by the cursor too.
    // The pipeline is built before, since building it can run the caller's code, see changeStreamPipeline.
    private Mono<DriverChangeStreamCursor> cursorAt(StartAt position, @Nullable SubscriptionFilter filter, Opening opening) {
        List<Document> pipeline = changeStreamPipeline(filter);
        // Decoded here for the same reason, since a custom checkpoint's asString is the caller's code and runs outside
        // the Mono that opens the cursor
        final MongoCommons.DecodedStartPosition decodedPosition;
        try {
            decodedPosition = MongoCommons.decodeStartPosition(position, new SubscriptionModelContext(ReactorMongoSubscriptionModel.class));
        } catch (UnsupportedStartAtException e) {
            throw refusedOrItself(e);
        }
        final Mono<ChangeStreamPublisher<Document>> changeStream;
        try {
            changeStream = changeStreamAt(decodedPosition, pipeline);
        } catch (RuntimeException e) {
            opening.raisedByCursor(e);
            throw e;
        }
        return changeStream.flatMap(DriverChangeStreamCursor::open).doOnError(opening::raisedByCursor);
    }

    // Waits for the next batch, and every QUIET_POSITION_CHECK_INTERVAL meanwhile looks for a quiet position. Nothing is
    // read ahead, since a token read while a batch is still being handled could be past an event its action hasn't had.
    private Mono<Void> nextBatch(InternalSubscription internalSubscription, Run run, DriverChangeStreamCursor cursor, Opening opening) {
        Sinks.One<List<ChangeStreamDocument<Document>>> batch = Sinks.one();
        cursor.next().subscribe(batch::tryEmitValue, throwable -> {
            opening.raisedByCursor(throwable);
            batch.tryEmitError(throwable);
        }, () -> batch.tryEmitValue(List.of()));
        TokenWatch tokenWatch = new TokenWatch();
        return Mono.defer(() -> quietPositionHandlers(internalSubscription.subscriptionId, run)
                        .flatMap(quietPositionHandlers -> Mono.firstWithSignal(batch.asMono().map(Optional::of), Mono.delay(QUIET_POSITION_CHECK_INTERVAL).thenReturn(Optional.<List<ChangeStreamDocument<Document>>>empty()))
                                .flatMap(read -> read.isPresent() ? Mono.just(read)
                                        : run.step(() -> checkQuietPosition(internalSubscription, run, cursor, tokenWatch, quietPositionHandlers, opening)).thenReturn(read))))
                .repeat()
                .filter(Optional::isPresent)
                .next()
                .flatMap(read -> {
                    if (!read.get().isEmpty()) {
                        opening.read();
                    }
                    return run.step(() -> handle(internalSubscription, run, read.get()));
                });
    }

    // Tells the listeners that store restart positions where a restart after lost history opens, inside a step, before
    // the change stream opens there. A process that stops before the next save then resumes from it, not from the lost
    // position. Only while the position opened from is the one the restart put in place, so a later run after a pause
    // and a plain resume still stores it, and a resume at a position of its own or an opening at the present for another
    // reason stores nothing. The store stays owed by the position the restart was pinned to until it succeeds, so an
    // opening from that position after a pause during the store stores it before the stream opens
    private RestartStore restartPositionStore(InternalSubscription internalSubscription, Run run) {
        AtomicReference<@Nullable StartAt> pendingAt = internalSubscription.restartPendingAt;
        return (owedBy, opensFrom, restartedFrom) -> {
            if (!pendingAt.compareAndSet(owedBy, opensFrom)) {
                return Mono.empty();
            }
            return run.step(() -> Flux.fromIterable(historyLossListeners)
                            .ofType(RestartPositionStoringListener.class)
                            .concatMap(listener -> listener.restartingAfterHistoryLoss(internalSubscription.subscriptionId, restartedFrom, run))
                            .then(Mono.<Void>fromRunnable(() -> pendingAt.compareAndSet(opensFrom, null))))
                    .doOnError(__ -> pendingAt.compareAndSet(opensFrom, owedBy));
        };
    }

    // Stores where a restart after lost history opens when owedBy owes that store, and moves what owes it to opensFrom
    // until the store succeeds. A failed store gives it back to owedBy
    @FunctionalInterface
    private interface RestartStore {
        RestartStore NONE = (owedBy, opensFrom, restartedFrom) -> Mono.empty();

        Mono<Void> store(StartAt owedBy, StartAt opensFrom, Checkpoint restartedFrom);
    }

    // Asked before every wait for a batch, inside a step, so a listener answers before it knows what the wait brings
    private Mono<List<Function<Checkpoint, Mono<Void>>>> quietPositionHandlers(String subscriptionId, Run run) {
        if (quietPositionListeners.isEmpty()) {
            return Mono.just(List.of());
        }
        return run.step(() -> Flux.fromIterable(quietPositionListeners)
                .concatMap(listener -> listener.beforeReading(subscriptionId))
                .collectList());
    }

    // Runs inside a step. Moves the position to a token the watch confirms and hands that position to the quiet position handlers.
    private Mono<Void> checkQuietPosition(InternalSubscription internalSubscription, Run run, DriverChangeStreamCursor cursor, TokenWatch tokenWatch, List<Function<Checkpoint, Mono<Void>>> quietPositionHandlers,
                                          Opening opening) {
        BsonDocument token = tokenWatch.confirmed(cursor.postBatchResumeToken());
        if (token == null) {
            return Mono.empty();
        }
        opening.reached(token);
        // With the acknowledged events the change stream hasn't delivered again yet. The watch confirmed the token only
        // after every event before it was handled in order, and handling one of them removed it, see deliver.
        @Nullable AcknowledgedEvents acknowledged = internalSubscription.acknowledged.get();
        Checkpoint quietPosition = acknowledged == null ? new MongoResumeTokenCheckpoint(token) : AcknowledgedCheckpoint.of(new MongoResumeTokenCheckpoint(token), acknowledged.evidence());
        run.move(internalSubscription.currentStartAt, StartAt.checkpoint(new MongoResumeTokenCheckpoint(token)));
        return Flux.fromIterable(quietPositionHandlers)
                .concatMap(quietPositionHandler -> quietPositionHandler.apply(quietPosition))
                .then()
                // So a save of the quiet position is reserved only while the run that confirmed it is open
                .contextWrite(context -> context.put(NativeRun.CONTEXT_KEY, run));
    }

    // Runs inside a step. The action gets each event, and the position moves past an event once the action's Mono for
    // it has completed, so a pause, a cancel or a restart delivers again at most the event in hand.
    private Mono<Void> handle(InternalSubscription internalSubscription, Run run, List<ChangeStreamDocument<Document>> documents) {
        if (documents.isEmpty()) {
            return Mono.error(new IllegalStateException("MongoDB closed the change stream cursor on collection " + eventCollection));
        }
        return Flux.fromIterable(documents)
                .concatMap(document -> {
                    MongoResumeTokenCheckpoint checkpoint = new MongoResumeTokenCheckpoint(requireNonNull(document.getResumeToken()));
                    Optional<CloudEvent> cloudEvent = MongoCloudEventsToJsonDeserializer.deserializeToCloudEvent(document, timeRepresentation);
                    if (cloudEvent.isEmpty()) {
                        run.move(internalSubscription.currentStartAt, StartAt.checkpoint(checkpoint));
                        return Mono.empty();
                    }
                    return deliver(internalSubscription, run, new CheckpointAwareCloudEvent(cloudEvent.get(), checkpoint));
                })
                .then();
    }

    private Mono<Void> deliver(InternalSubscription internalSubscription, Run run, CloudEvent cloudEvent) {
        Checkpoint position = CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(cloudEvent);
        StartAt afterEvent = StartAt.checkpoint(position);
        // Decided here, inside the step, so neither reading ahead nor deserializing an event retires the evidence of one.
        // An event a catch-up acknowledged is not delivered again, and the position moves past it with the evidence of
        // it gone. Any other event is stored with the evidence as it is now, frozen before the action runs, see ADR 192.
        @Nullable AcknowledgedEvents acknowledged = internalSubscription.acknowledged.get();
        if (acknowledged != null && acknowledged.remove(AcknowledgedEvidence.Key.of(cloudEvent))) {
            if (acknowledged.isEmpty()) {
                internalSubscription.acknowledged.compareAndSet(acknowledged, null);
            }
            run.move(internalSubscription.currentStartAt, afterEvent);
            return Mono.empty();
        }
        @Nullable CheckpointCandidate candidate = acknowledged == null ? null : new CheckpointCandidate(cloudEvent, AcknowledgedCheckpoint.of(position, acknowledged.evidence()));
        return delivered(internalSubscription, run, cloudEvent, afterEvent, candidate);
    }

    private Mono<Void> delivered(InternalSubscription internalSubscription, Run run, CloudEvent cloudEvent, StartAt afterEvent, @Nullable CheckpointCandidate candidate) {
        String subscriptionId = internalSubscription.subscriptionId;
        // The action's own error is retried here, with the same backoff the change stream restarts with, mirroring the
        // blocking models' RetryStrategy around the handler (no attempt cap by default). Mono.defer, because a retry must
        // call the action again the way the blocking RetryStrategy calls the handler again: subscribing again to whatever
        // Mono the first call returned would replay that attempt's failure forever. A pause cancels a pending retry. The
        // run goes with the call, so a catch-up that holds the call back once the run closed runs no action for it, see
        // NativeRun. A NewerCheckpointRefusal is not retried, since no attempt can make the refused save, and it ends the
        // run through the read retry instead.
        return Mono.defer(() -> internalSubscription.action.apply(cloudEvent)
                        .contextWrite(context -> candidate == null ? context.put(NativeRun.CONTEXT_KEY, run)
                                : context.put(NativeRun.CONTEXT_KEY, run).put(CheckpointCandidate.CONTEXT_KEY, candidate)))
                .retryWhen(unboundedBackoff()
                        .filter(error -> !NewerCheckpointRefusal.isIn(error))
                        .doBeforeRetry(retrySignal -> log.warn("Action for subscription {} failed, will retry (attempt {})", subscriptionId, retrySignal.totalRetries() + 1, retrySignal.failure())))
                .then(Mono.fromRunnable(() -> run.move(internalSubscription.currentStartAt, afterEvent)));
    }

    // Built the way ReactiveMongoOperations.changeStream builds it
    private Mono<ChangeStreamPublisher<Document>> changeStreamAt(MongoCommons.DecodedStartPosition position, List<Document> pipeline) {
        return mongo.getCollection(eventCollection).map(collection -> {
            ChangeStreamPublisher<Document> changeStream = collection.watch(pipeline, Document.class).fullDocument(FullDocument.DEFAULT);
            // A position at an operation time maps to startAtOperationTime, which includes an operation at exactly the
            // given time.
            return position.applyTo(changeStream, ChangeStreamPublisher::startAfter, ChangeStreamPublisher::startAtOperationTime);
        });
    }

    // The stages ReactiveMongoOperations.changeStream would build for the filter. Built before the change stream opens,
    // outside what counts as raised by its cursor, since a Bson stage's toBsonDocument and a custom converter mapping a
    // filter value are the caller's code, and a 286 from them says nothing about this change stream's history.
    private List<Document> changeStreamPipeline(@Nullable SubscriptionFilter filter) {
        return filter == null ? List.of() : ApplyFilterToChangeStreamOptionsBuilder.changeStreamPipeline(timeRepresentation, filter, filterContext());
    }

    // The same mapping of filter values ReactiveMongoOperations.changeStream uses
    private AggregationOperationContext filterContext() {
        MongoConverter converter = mongo.getConverter();
        return new TypeBasedAggregationOperationContext(Object.class, converter.getMappingContext(), new QueryMapper(converter), FieldLookupPolicy.relaxed());
    }

    // One spec for both retry sites, so the action retry cannot drift from the backoff the change stream restarts with.
    private RetryBackoffSpec unboundedBackoff() {
        return Retry.backoff(Long.MAX_VALUE, config.minBackoff).maxBackoff(config.maxBackoff);
    }

    // Reads through ReactiveMongoOperations.changeStream. recordOpeningPosition compares and sets the position, opened is
    // told where the change stream opens, and onSubscribe runs when the change stream is subscribed to.
    // A subscribe here doesn't say whether the server accepted the position, so where a dynamic position opens is
    // recorded as the stream opens and given back on an error cannotOpenAt matches before a document is read.
    // recordedUntilRead holds that opening across the subscription's runs and retries, since the rejection can come
    // after a pause or another failure has opened the stream again at the recorded position. whileOpen records, gives
    // back and clears the opening only while the run is open, so a run a pause has closed doesn't touch it and the run
    // after it can still give it back. A 280 for the resume token an opening sent is recorded in refusedResumeTokens
    // outside the lock, and moves no position. opening is the caller's, shared by its retries, and each opening starts
    // it again, so the caller's retry can tell what this change stream's own cursor raised
    private Flux<CloudEvent> changeStream(@Nullable String subscriptionId, @Nullable Object subscribe, @Nullable SubscriptionFilter filter, AtomicReference<StartAt> currentStartAt, AtomicReference<Present> presentAt,
                                          AtomicReference<@Nullable OpenedAt> recordedUntilRead, RefusedResumeTokens refusedResumeTokens, Consumer<Runnable> whileOpen, BiPredicate<StartAt, StartAt> recordOpeningPosition,
                                          Consumer<OpenedAt> opened, Consumer<StartAt> onDocumentRead, Runnable onSubscribe, Opening opening,
                                          RestartStore storeRestart) {
        SubscriptionModelContext subscriptionModelContext = new SubscriptionModelContext(ReactorMongoSubscriptionModel.class);
        return openingPosition(subscriptionId, subscribe, currentStartAt, presentAt, refusedResumeTokens, recordOpeningPosition, (openedAt, atThePresent) -> {
            opened.accept(openedAt);
            opening.opened(openedAt);
            opening.startedFrom(openedAt, atThePresent);
            whileOpen.accept(() -> {
                if (MongoCommons.recordWhereItOpened(openedAt, recordOpeningPosition) && currentStartAt.get() == openedAt.openingPosition()) {
                    recordedUntilRead.set(openedAt);
                }
            });
        }, storeRestart).<CloudEvent>flatMapMany(openingPosition -> {
            // builder::resumeAt maps to the driver's startAtOperationTime here rather than to a resume token,
            // and that includes an operation stamped at exactly the given time.
            final ChangeStreamOptionsBuilder builder;
            try {
                builder = MongoCommons.applyStartPosition(ChangeStreamOptions.builder(), ChangeStreamOptionsBuilder::startAfter, ChangeStreamOptionsBuilder::resumeAt, openingPosition, subscriptionModelContext);
            } catch (UnsupportedStartAtException e) {
                throw refusedOrItself(e);
            }
            // As stages, so ReactiveMongoOperations.changeStream maps no filter value while creating the change stream
            List<Document> pipeline = changeStreamPipeline(filter);
            final ChangeStreamOptions changeStreamOptions = pipeline.isEmpty() ? builder.build() : builder.filter(pipeline.toArray(Document[]::new)).build();
            // What creating the change stream throws counts as raised by its cursor
            final Flux<ChangeStreamEvent<Document>> changeStream;
            try {
                changeStream = mongo.changeStream(eventCollection, changeStreamOptions, Document.class);
            } catch (RuntimeException e) {
                opening.raisedByCursor(e);
                throw e;
            }
            // "Started" only means the change stream Flux was subscribed to, not that the server acknowledged
            // the command and the cursor is positioned, since the Flux gives no signal for a read that returns no
            // events. Weaker than NativeMongoSubscriptionModel's latch, which only fires after that round trip
            // completes, and than readsWithQuietPositions, which asks MongoDB whether it can resume before a run first
            // starts at a position of the past.
            return changeStream
                    .doOnError(opening::raisedByCursor)
                    .doOnSubscribe(subscription -> onSubscribe.run())
                    .flatMap(changeEvent -> {
                        ChangeStreamDocument<Document> raw = changeEvent.getRaw();
                        if (raw == null) {
                            // Mirrors SpringMongoSubscriptionModel's defensive check. Not expected, but skipping
                            // this event beats an NPE that retries the whole subscription.
                            log.error("Internal error: ChangeStreamEvent for collection {} had a null raw document", eventCollection);
                            return Mono.empty();
                        }
                        MongoResumeTokenCheckpoint checkpoint = new MongoResumeTokenCheckpoint(requireNonNull(raw.getResumeToken()));
                        // Advances the tracked position for every document received, even ones that don't
                        // deserialize into a delivered CloudEvent, mirroring NativeMongoSubscriptionModel, so
                        // a resubscribe resumes gap-free. In one hold of the run's lock with the clear, so a pause
                        // can't leave the opening recorded after the read counted the run as opened.
                        opening.read();
                        whileOpen.accept(() -> {
                            onDocumentRead.accept(StartAt.checkpoint(checkpoint));
                            recordedUntilRead.set(null);
                        });
                        return MongoCloudEventsToJsonDeserializer.deserializeToCloudEvent(raw, timeRepresentation)
                                .map(cloudEvent -> new CheckpointAwareCloudEvent(cloudEvent, checkpoint))
                                .map(Mono::just)
                                .orElse(Mono.empty());
                    });
        }).doOnError(throwable -> {
            if (cannotOpenAt(throwable)) {
                // Judged outside the lock, see Opening
                RefusalBound bound = opening.refusalBound(throwable);
                whileOpen.accept(() -> {
                    OpenedAt recorded = recordedUntilRead.getAndSet(null);
                    if (recorded != null) {
                        // The dynamic position comes back with the bound of a refused token, see RefusalBound
                        StartAt restored = bound == null ? recorded.tracked() : bound.applyTo(recorded.tracked());
                        if (recordOpeningPosition.test(recorded.openingPosition(), restored)) {
                            // Puts back the opening that tracked the dynamic position, since a later opening at the recorded
                            // position replaced it, and lostFrom would then name no checkpoint
                            opened.accept(restored == recorded.tracked() ? recorded : recorded.withTracked(restored));
                        }
                    }
                });
            }
        }).onErrorMap(throwable -> opening.refusedResumeTokenOrItself(subscriptionId, throwable, refusedResumeTokens));
    }

    // Does what MongoCommons.resolveOpeningPosition does without blocking, and opens at presentAt rather than at the
    // time the server answers. Its javadoc says why a position that resolves to the present is recorded before the
    // change stream opens. record compares and sets the position, and opened is told where the stream opens. Emits the
    // position to send MongoDB, which is the time inside a resume token refusedResumeTokens holds. storeRestart is
    // awaited with the position opened from and the present once the present is recorded, and before the position is
    // emitted. When it fails, the position goes back to the one it replaced, so the next opening asks for the same moment
    // again. An opening from a checkpoint first finishes a store that checkpoint still owes
    private Mono<StartAt> openingPosition(@Nullable String subscriptionId, @Nullable Object subscribe, AtomicReference<StartAt> currentStartAt, AtomicReference<Present> presentAt, RefusedResumeTokens refusedResumeTokens, BiPredicate<StartAt, StartAt> record,
                                          BiConsumer<OpenedAt, Boolean> opened, RestartStore storeRestart) {
        return Mono.defer(() -> {
            StartAt tracked = currentStartAt.get();
            return answerOf(subscriptionId, subscribe, tracked).flatMap(answer -> {
                @Nullable StartAt resolved = answer.orElse(null);
                final @Nullable OpenedAt openedAt;
                try {
                    openedAt = MongoCommons.opensAtThePresent(resolved) ? null : OpenedAt.of(requireNonNull(resolved), tracked, refusedResumeTokens);
                } catch (UnsupportedStartAtException e) {
                    throw refusedOrItself(e);
                }
                if (openedAt != null) {
                    // A pause during the store below leaves the pinned position in place with its store still owed
                    Mono<Void> owedStore = resolved instanceof StartAt.StartAtCheckpoint position ? storeRestart.store(tracked, tracked, position.checkpoint) : Mono.empty();
                    return owedStore
                            .then(Mono.fromRunnable(() -> opened.accept(openedAt, false)))
                            .thenReturn(openedAt.changeStreamPosition());
                }
                // presentAt holds a moment taken before the function was asked, so a late answer opens no later than it
                return operationTimeAsOf(presentAt.get())
                        .flatMap(operationTime -> {
                            // One instance in both positions, so a reopening from the recorded one is known by it
                            Checkpoint present = new MongoOperationTimeCheckpoint(operationTime);
                            StartAt pinned = MongoCommons.pinnedTo(tracked, present);
                            if (record.test(tracked, pinned)) {
                                StartAt openingPosition = StartAt.checkpoint(present);
                                return storeRestart.store(tracked, pinned, present)
                                        .doOnError(__ -> record.test(pinned, tracked))
                                        .then(Mono.fromRunnable(() -> opened.accept(new OpenedAt(openingPosition, pinned), true)))
                                        .thenReturn(openingPosition);
                            }
                            return openingPosition(subscriptionId, subscribe, currentStartAt, presentAt, refusedResumeTokens, record, opened, storeRestart);
                        });
            });
        });
    }

    // A dynamic position is the caller's function, which can block, so it's asked on a thread of its own. Neither the
    // thread that launched the run nor a subscription launched after it waits for the answer. A run that ends while the
    // function runs cancels this, so a late answer opens nothing. Optional, since a function that answers null opens at
    // the present. A subscribe with an id has at most one call of its function at a time, see askOnItsOwnThread
    private Mono<Optional<StartAt>> answerOf(@Nullable String subscriptionId, @Nullable Object subscribe, StartAt tracked) {
        final Mono<Optional<StartAt>> answer;
        if (!tracked.isDynamic()) {
            answer = Mono.fromCallable(() -> ask(tracked));
        } else if (subscriptionId == null || subscribe == null) {
            answer = Mono.fromCallable(() -> ask(tracked)).subscribeOn(DYNAMIC_START_POSITIONS);
        } else {
            answer = askOnItsOwnThread(subscriptionId, subscribe, tracked);
        }
        return answer.onErrorMap(UnsupportedStartAtException.class, ReactorMongoSubscriptionModel::refusedOrItself);
    }

    // Asks on a new thread once no earlier call of this subscribe's start position runs, and tracks the call from when
    // the function is called until it returns or throws. A run that finds an earlier call waits for it with a WARN, and
    // then a WARN every STILL_WAITING_FOR_AN_EARLIER_START_POSITION_CALL_EVERY. Ending the run cancels the wait, and
    // fromCallable checks for a cancel right before it calls. The callable answers null only when another run of the
    // subscribe took the call first, and the empty answer then starts the wait over. A run that finds
    // START_POSITION_CALLS_PER_ID calls of its id outstanding starts no thread and fails the way a function that throws
    // does, so the restart after the backoff asks again.
    private Mono<Optional<StartAt>> askOnItsOwnThread(String subscriptionId, Object subscribe, StartAt tracked) {
        return Mono.defer(() -> {
            Sinks.Empty<Void> earlier = startPositionCalls.get(subscribe);
            if (earlier != null) {
                return warnWhileAnEarlierCallRuns(subscriptionId, earlier.asMono()).then(askOnItsOwnThread(subscriptionId, subscribe, tracked));
            }
            StartPositionCall counted = StartPositionCall.take(outstandingStartPositionCalls, subscriptionId);
            if (counted == null) {
                return Mono.error(new IllegalStateException("Subscription " + subscriptionId + " did not ask its start position, since earlier calls of its start position have not returned."));
            }
            return Mono.<Optional<StartAt>>fromCallable(() -> {
                        if (!counted.begin()) {
                            return null;
                        }
                        Sinks.Empty<Void> call = Sinks.empty();
                        if (startPositionCalls.putIfAbsent(subscribe, call) != null) {
                            counted.giveBack();
                            return null;
                        }
                        try {
                            return ask(tracked);
                        } finally {
                            // Before the wake-up, so a run that waited for this call finds it no longer counted
                            counted.giveBack();
                            startPositionCalls.remove(subscribe, call);
                            call.tryEmitEmpty();
                        }
                    })
                    .subscribeOn(DYNAMIC_START_POSITIONS)
                    .doFinally(__ -> counted.giveBackUnlessBegun())
                    .switchIfEmpty(Mono.defer(() -> askOnItsOwnThread(subscriptionId, subscribe, tracked)));
        });
    }

    private static Mono<Void> warnWhileAnEarlierCallRuns(String subscriptionId, Mono<Void> earlierCallReturned) {
        return Mono.defer(() -> {
            log.warn("Subscription {} waits for an earlier call of its start position to return. The start position is asked again once that call returns.", subscriptionId);
            Disposable warnings = Flux.interval(STILL_WAITING_FOR_AN_EARLIER_START_POSITION_CALL_EVERY, STILL_WAITING_FOR_AN_EARLIER_START_POSITION_CALL_EVERY)
                    .subscribe(tick -> log.warn("Subscription {} is still waiting for an earlier call of its start position to return, after {} seconds. The start position is asked again once that call returns.",
                            subscriptionId, (tick + 1) * STILL_WAITING_FOR_AN_EARLIER_START_POSITION_CALL_EVERY.toSeconds()));
            return earlierCallReturned.doFinally(__ -> warnings.dispose());
        });
    }

    private static Optional<StartAt> ask(StartAt tracked) {
        return Optional.ofNullable(tracked.get(new SubscriptionModelContext(ReactorMongoSubscriptionModel.class)));
    }

    // Where a change stream that starts at the present opens, see MongoCommons.startOf. Asks the server only when
    // subscribed to.
    private Mono<BsonTimestamp> operationTimeAsOf(Present present) {
        return Mono.defer(() -> mongo.executeCommand(MongoCommons.SERVER_CLOCK_COMMAND))
                .onErrorResume(throwable -> hasMongoErrorCode(throwable, MongoCommons.COMMAND_NOT_FOUND_ERROR_CODE),
                        __ -> mongo.executeCommand(MongoCommons.LEGACY_SERVER_CLOCK_COMMAND))
                // An empty reply would complete the change stream Flux with no error, so nothing would restart it
                .switchIfEmpty(Mono.error(() -> new IllegalStateException("MongoDB returned no reply to " + MongoCommons.SERVER_CLOCK_COMMAND.toJson())))
                .flatMap(reply -> {
                    BsonTimestamp helloStart = MongoCommons.operationTimeAsOf(reply, nanoTime.getAsLong() - present.nanoTime());
                    if (helloStart == null) {
                        return Mono.error(new NoServerClockException(reply));
                    }
                    BsonTimestamp start = MongoCommons.startOf(helloStart, present.knownClusterTime(), KNOWN_CLUSTER_TIME_MAX_AGE);
                    log.debug("Opening at {}, from the server's clock {} and the cluster time {} the client knew", start, helloStart, present.knownClusterTime());
                    return Mono.just(start);
                });
    }

    private Present presentNow() {
        // The cluster time first, so a write through the same client that comes after the moment can't have advanced
        // it before it's read
        BsonTimestamp known = knownClusterTime.read();
        return new Present(nanoTime.getAsLong(), known);
    }

    // The moment StartAt.now() and the model default stand for, and the newest cluster time the client knew then
    private record Present(long nanoTime, @Nullable BsonTimestamp knownClusterTime) {
    }

    // Asks the listeners in the order they were added when the history from the position the run opened at is lost,
    // and the first that takes the subscription over gets it. True when one took it over, or when one threw, which is
    // logged and asked again once the run reads again after its backoff
    private boolean takenOverAfterHistoryLoss(InternalSubscription internalSubscription, Run run, Throwable throwable, Opening opening) {
        if (historyLossListeners.isEmpty() || !opening.lostItsHistory(throwable)) {
            return false;
        }
        String subscriptionId = internalSubscription.subscriptionId;
        Checkpoint lostFrom = MongoCommons.lostFrom(internalSubscription.currentStartAt.get(), run.openedAt());
        if (lostFrom == null) {
            return false;
        }
        // Before the listeners, which can record the loss on the subscription now holding the id
        if (!isCurrent(internalSubscription, run)) {
            log.debug("There was not enough oplog to resume subscription {} from {}, but it was paused, resumed or cancelled meanwhile, so no listener is asked.",
                    subscriptionId, lostFrom.asString(), throwable);
            return true;
        }
        HistoryLossHandling.TakeOver takeOver = null;
        try {
            for (HistoryLossListener listener : historyLossListeners) {
                // A catch-up is told the run, so it can tell a late report from one of the run that reads now
                HistoryLossHandling handling = listener instanceof RunBoundHistoryLossListener runBound ? runBound.handleHistoryLoss(subscriptionId, lostFrom, run)
                        : listener.handleHistoryLoss(subscriptionId, lostFrom);
                if (handling instanceof HistoryLossHandling.TakeOver taken) {
                    takeOver = taken;
                    break;
                }
            }
        } catch (RuntimeException e) {
            e.addSuppressed(throwable);
            log.warn("There was not enough oplog to resume subscription {} from {}, and a listener failed when asked what to do about it, so it reads again after its backoff and the listeners are asked again.",
                    subscriptionId, lostFrom.asString(), e);
            return true;
        }
        if (takeOver == null) {
            return false;
        }
        // Before the pause closes the run, since the subscription has started once a listener holds it
        run.markStarted();
        Run paused;
        synchronized (this) {
            paused = isCurrent(internalSubscription, run) ? pause(subscriptionId) : null;
        }
        if (paused == null) {
            log.debug("There was not enough oplog to resume subscription {} from {}, and a listener took it over, but it was paused, resumed or cancelled meanwhile, so the takeover is dropped.",
                    subscriptionId, lostFrom.asString(), throwable);
            return true;
        }
        closeOutsideTheMonitor(paused);
        log.warn("There was not enough oplog to resume subscription {} from {}, so it is paused, and a listener took it over.", subscriptionId, lostFrom.asString(), throwable);
        try {
            takeOver.afterPause().run();
        } catch (RuntimeException e) {
            log.error("The listener that took subscription {} over after its history was lost failed once it was paused, so it stays paused. Resuming it starts it again.", subscriptionId, e);
        }
        return true;
    }

    // Whether run is still the one the subscription reads with, which a pause, a cancel and a shutdown end
    private boolean isCurrent(InternalSubscription internalSubscription, Run run) {
        synchronized (this) {
            return !shutdown && internalSubscription.run == run && runningSubscriptions.get(internalSubscription.subscriptionId) == internalSubscription;
        }
    }

    // A catch-up's position, and a checkpoint that holds no position, stop the subscription instead of going round the
    // retry. Neither opens a change stream. Any other refusal is thrown as it is, since a listener or an action can
    // throw the same type, and that one restarts
    private static RuntimeException refusedOrItself(UnsupportedStartAtException e) {
        return MongoCommons.isStartPositionRefusal(e) ? new StartPositionRefused(e) : e;
    }

    // ChangeStreamHistoryLost (286) restarts from StartAt.now() only when configured to. Everything else
    // (failover, transient network error, anything the driver itself couldn't resume) restarts from the
    // tracked position. Mirrors NativeMongoSubscriptionModel and SpringMongoSubscriptionModel.
    // A resume token MongoDB refused with 280 comes as a ResumeTokenRefused, see Opening. A 286 that the change
    // stream's own cursor didn't raise, such as one a quiet-position listener threw, restarts from the tracked position
    private boolean shouldRestart(@Nullable String subscriptionId, Throwable throwable, Runnable restartAtThePresent, Opening opening) {
        String subscription = subscriptionId == null ? "the subscription" : "subscription " + subscriptionId;
        if (throwable instanceof NoServerClockException) {
            log.error("Cannot work out where to start {}, will not restart subscription!", subscription, throwable);
            return false;
        }
        if (throwable instanceof StartPositionRefused refused) {
            log.error("Cannot open the change stream of {} at its start position, will not restart subscription!", subscription, refused.refusal);
            return false;
        }
        if (opening.lostItsHistory(throwable)) {
            if (config.restartSubscriptionsOnChangeStreamHistoryLost) {
                log.warn("There was not enough oplog to resume {}, will restart subscription from current time. The events from the lost position up to the restart are skipped.", subscription, throwable);
                restartAtThePresent.run();
                return true;
            } else {
                // An unnamed subscription stores no checkpoint, and instances can only compete for one with an id
                log.error("There was not enough oplog to resume {}, will not restart subscription! {}", subscription, subscriptionId == null
                        ? "Consider using a catch-up subscription to get up to speed if needed."
                        : "Consider removing its checkpoint from the durable storage when one stores it, or use a catch-up subscription to get up to speed if needed. "
                          + SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT, throwable);
                return false;
            }
        }
        if (throwable instanceof ResumeTokenRefused refused) {
            if (refused.firstRefusal) {
                log.warn(MongoCommons.resumeTokenRefusedFallbackMessage(subscriptionId, refused.resumeToken, refused.fallBackTo), refused.getCause());
            } else {
                log.debug("MongoDB refused the resume token {} of {} again, so it opens at the time inside it.", refused.resumeToken.toJson(), subscription, refused.getCause());
            }
            return true;
        }
        log.warn("Error caught for change stream of {}: {} {}. Will restart!", subscription, throwable.getClass().getName(), throwable.getMessage(), throwable);
        return true;
    }

    // Spring wraps the driver's exception, and the driver's cursor hands it over as it is
    private static boolean isChangeStreamHistoryLost(Throwable throwable) {
        Throwable cause = throwable instanceof UncategorizedMongoDbException ? throwable.getCause() : throwable;
        return cause instanceof MongoCommandException mongoCommandException && mongoCommandException.getErrorCode() == MongoCommons.CHANGE_STREAM_HISTORY_LOST_ERROR_CODE;
    }

    // What the server answers when it can't open a change stream at the position asked for. FailedToParse (9) for a
    // token it can't read, ChangeStreamFatalError (280) for a token it can't find, such as one of another collection,
    // and ChangeStreamHistoryLost (286) for a position its oplog no longer reaches. A 286 can also come after the stream
    // opened, and Spring's changeStream can't tell the two apart
    private static boolean cannotOpenAt(Throwable throwable) {
        return hasMongoErrorCode(throwable, 9) || hasMongoErrorCode(throwable, 280) || hasMongoErrorCode(throwable, MongoCommons.CHANGE_STREAM_HISTORY_LOST_ERROR_CODE);
    }

    private static boolean hasMongoErrorCode(Throwable throwable, int errorCode) {
        for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
            if (cause instanceof MongoCommandException mongoCommandException && mongoCommandException.getErrorCode() == errorCode) {
                return true;
            }
        }
        return false;
    }

    /**
     * Completes empty when the server prohibits the {@code hostInfo} command, which is what a shared Atlas
     * cluster does. See {@link CheckpointAwareSubscriptionModel#globalCheckpoint()} for what an empty completion
     * means to a caller. A transient failure, such as a lost connection, a server selection timeout or a primary that
     * stepped down, is asked again with the backoff that
     * {@link ReactorMongoSubscriptionModelConfig#backoff(Duration, Duration)} sets, until MongoDB answers or the
     * subscriber cancels, whether or not the client sets {@code timeoutMS}. A shutdown of this model doesn't end it.
     * Every failed attempt is logged at warn level. Any other failure fails the {@code Mono} at once, and so does a
     * server selection timeout whose message names wrong credentials or a certificate the client refuses.
     */
    @Override
    public Mono<Checkpoint> globalCheckpoint() {
        // Increment by 1 so the resume position lands after the most recently written event, matching
        // SpringMongoSubscriptionModel, avoiding a replay.
        return mongo.executeCommand(new Document("hostInfo", 1))
                .retryWhen(unboundedBackoff().filter(MongoCommons::isTransientFailure)
                        .doBeforeRetry(retrySignal -> log.warn("Asking MongoDB for the global checkpoint failed with {}: {}. Will ask again.",
                                retrySignal.failure().getClass().getName(), retrySignal.failure().getMessage(), retrySignal.failure())))
                .map(document -> MongoCommons.getServerOperationTime(document, 1))
                .onErrorResume(UncategorizedMongoDbException.class, throwable -> {
                    if (throwable.getCause() instanceof MongoCommandException) {
                        // Happens when the server prohibits "hostInfo" (e.g. shared Atlas clusters), falls
                        // back to the client's current time.
                        log.warn(cannotFindGlobalCheckpointErrorMessage(throwable.getCause()));
                        return Mono.empty();
                    } else {
                        return Mono.error(throwable);
                    }
                })
                .map(MongoOperationTimeCheckpoint::new);
    }

    /**
     * Opens a change stream at {@code checkpoint} and closes it again. Emits {@code false} when MongoDB refuses to
     * open it because the oplog no longer reaches back to {@code checkpoint}. When MongoDB can't find the event of a
     * resume token, with error 280, it opens at the time inside the token instead, as a subscription does, and fails
     * the {@code Mono} when the token holds no time. A transient failure, such as a lost
     * connection, a timeout or a primary that stepped down, is asked again with the backoff that
     * {@link ReactorMongoSubscriptionModelConfig#backoff(Duration, Duration)} sets, until MongoDB answers or the
     * subscriber cancels, whether or not the client sets {@code timeoutMS}. Every failed attempt is logged at warn level.
     * Lost history is never asked again, and any other failure fails the {@code Mono} at once, as does a server selection
     * timeout whose message names wrong credentials or a certificate the client refuses.
     */
    @Override
    public Mono<Boolean> canResumeFrom(Checkpoint checkpoint) {
        requireNonNull(checkpoint, Checkpoint.class.getSimpleName() + " cannot be null");
        return Mono.defer(() -> MongoCommons.changeStreamHistoryProbe(eventCollection, checkpoint)
                // Only the command is asked again, so a checkpoint this model cannot read fails at once
                .map(probe -> mongo.executeCommand(probe)
                        .retryWhen(unboundedBackoff().filter(MongoCommons::isTransientFailure)
                                .doBeforeRetry(retrySignal -> log.warn("Asking MongoDB whether collection {} can resume from checkpoint {} failed with {}: {}. Will ask again.",
                                        eventCollection, checkpoint.asString(), retrySignal.failure().getClass().getName(), retrySignal.failure().getMessage(), retrySignal.failure())))
                        .flatMap(reply -> MongoCommons.killChangeStreamHistoryProbeCursor(eventCollection, reply)
                                // The server closes an idle cursor on its own after a while
                                .map(killCursors -> mongo.executeCommand(killCursors).onErrorResume(__ -> Mono.empty()).then())
                                .orElse(Mono.empty())
                                .thenReturn(true))
                        .onErrorResume(MongoCommons::isChangeStreamHistoryLost, __ -> Mono.just(false))
                        // A subscription reopens at the time inside a token MongoDB refuses, so that time is what has to be in the oplog
                        .onErrorResume(throwable -> MongoCommons.isChangeStreamResumeTokenNotFound(throwable) && MongoCommons.clusterTimeOf(checkpoint) != null,
                                __ -> canResumeFrom(new MongoOperationTimeCheckpoint(requireNonNull(MongoCommons.clusterTimeOf(checkpoint))))))
                .orElseGet(() -> Mono.just(true)));
    }

    /**
     * Adds a listener that is asked what to do with a subscription with an id that can't resume, because the oplog no
     * longer reaches back to the position it opens at. It is asked before the model restarts the subscription from
     * the present or ends it, as {@code restartSubscriptionsOnChangeStreamHistoryLost} configures. The listeners are
     * asked only when there is a checkpoint to name as where the history is lost from. That is the checkpoint the
     * subscription holds, or, while it still holds the position its change stream opened from, the checkpoint the
     * change stream opened at, so a dynamic position gets them asked too.
     */
    @Override
    public void addHistoryLossListener(HistoryLossListener listener) {
        historyLossListeners.add(requireNonNull(listener, HistoryLossListener.class.getSimpleName() + " cannot be null"));
    }

    @Override
    public void removeHistoryLossListener(HistoryLossListener listener) {
        historyLossListeners.remove(listener);
    }

    @Override
    public void addQuietPositionListener(QuietPositionListener listener) {
        quietPositionListeners.add(requireNonNull(listener, QuietPositionListener.class.getSimpleName() + " cannot be null"));
    }

    @Override
    public void removeQuietPositionListener(QuietPositionListener listener) {
        quietPositionListeners.remove(listener);
    }

    /**
     * Answers with the position a subscription started with {@link StartAt#now()} at the time of this call would start
     * from, see the class documentation. The model reads the newest cluster time the driver has seen when this method
     * is called, and asks the server for its clock when the returned {@code Mono} is subscribed to.
     * <p>
     * A subscription started from the answer receives every event written after the call through the same
     * {@code MongoClient}, and every event another client writes to a replica set unless another member becomes primary
     * in between, as long as the cluster time the driver had seen is at most 15 seconds older than the server's clock.
     * It can also receive the events written up to 16 seconds before the call, plus the time the reply took to reach
     * the client.
     * <p>
     * Fails when the server can't be reached. Completes empty when the reply to {@code hello} has no {@code localTime},
     * and logs a {@code WARN} that shows the reply. A subscription of this model that opens at the present stops on such
     * a reply instead of restarting, and an empty answer is how
     * {@link CheckpointAwareSubscriptionModel#globalCheckpointAsOfNow()} reports a problem the model can't resolve.
     * <p>
     * When the driver's cluster time can't be used, the answer is the start of the second the server's clock showed at
     * the call, and it can be later than the call, so that a subscription started from it skips the events written in
     * between. That happens when the server's clock is stepped forward between the call and the reply, after a failover
     * to a replica set member whose clock is ahead, and when the question goes to a {@code mongos} whose clock is ahead
     * of the shard that writes.
     */
    @Override
    public Mono<Checkpoint> globalCheckpointAsOfNow() {
        return operationTimeAsOf(presentNow())
                .<Checkpoint>map(MongoOperationTimeCheckpoint::new)
                .onErrorResume(NoServerClockException.class, noServerClock -> {
                    log.warn("globalCheckpointAsOfNow() answers empty, since MongoDB gives no position. {}", noServerClock.getMessage());
                    return Mono.empty();
                });
    }

    /**
     * Pause an individual subscription. The change stream behind it is closed and the {@code Mono} of an action still
     * running is cancelled, but the position it has read to is kept, so {@link #resumeSubscription(String)} continues
     * from there and events written while it was paused are delivered rather than skipped.
     *
     * @see #resumeSubscription(String)
     */
    @Override
    public void pauseSubscription(String subscriptionId) {
        Run run;
        synchronized (this) {
            if (shutdown) {
                throw new SubscriptionModelShutdownException(ReactorMongoSubscriptionModel.class.getSimpleName() + " is shutdown");
            }
            requireKnown(subscriptionId);
            if (isPaused(subscriptionId)) {
                throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
            }
            run = pause(subscriptionId);
            // A run that ends frees its id without the monitor, so the id can be gone by now
            if (run == null) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
        }
        closeOutsideTheMonitor(run);
    }

    // Holds the monitor, and returns the run to close once it's released
    private @Nullable Run pause(String subscriptionId) {
        InternalSubscription internalSubscription = runningSubscriptions.remove(subscriptionId);
        if (internalSubscription == null) {
            return null;
        }
        pausedSubscriptions.put(subscriptionId, internalSubscription);
        Run run = internalSubscription.run;
        internalSubscription.run = null;
        if (run != null) {
            run.detach();
        }
        return run;
    }

    // Closing cancels the Mono of a running action, and cancelling runs the caller's code
    private static void closeOutsideTheMonitor(@Nullable Run run) {
        if (run != null) {
            run.close();
        }
    }

    /**
     * Resume a paused subscription from the change stream position it had read to, so that nothing written while it
     * was paused is lost. The resumed subscription reads nothing until the {@code Mono} of an action the pause
     * cancelled has been cancelled.
     * <p>
     * Delivery is <i>at least once</i> across a pause: an event whose action's {@code Mono} had not completed when
     * the subscription was paused, and every event another consumer of the same subscription id handled in the
     * meantime, is handed to this action again on resume. That is deliberate, since wasted work is the cheaper
     * mistake, and it means actions must be idempotent. While the model reads through the driver's change stream
     * cursor, a subscription that matched nothing for a while has moved its position to the token MongoDB sent with a
     * batch that had no event for it, so it resumes from there rather than from its last event. A subscription started
     * with {@code StartAt.now()} or the model default starts from the moment {@code subscribe(..)} was called, and one
     * paused before it read anything resumes from that moment too, so the events written since are delivered, as long
     * as the oplog still holds that time. When it no longer does, the resume gets the handling that
     * {@code restartSubscriptionsOnChangeStreamHistoryLost} configures.
     *
     * @see #pauseSubscription(String)
     */
    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        RunStart runStart;
        synchronized (this) {
            if (shutdown) {
                throw new SubscriptionModelShutdownException(ReactorMongoSubscriptionModel.class.getSimpleName() + " is shutdown");
            }
            requireKnown(subscriptionId);
            if (isRunning(subscriptionId)) {
                throw new SubscriptionAlreadyRunningException(subscriptionId);
            }
            InternalSubscription internalSubscription = pausedSubscriptions.remove(subscriptionId);
            // A run that ends frees its id without the monitor, so the id can be gone by now
            if (internalSubscription == null) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
            running = true;
            // Reuses the same currentStartAt reference so resume continues from the position the paused run reached,
            // not the original StartAt.
            runStart = startRun(internalSubscription);
        }
        return launch(runStart);
    }

    /**
     * Resumes a paused subscription at {@code startAt}, as {@link #resumeSubscription(String)} resumes it from the
     * position it had read to. {@link StartAt#now()} and the model default resume it from the moment of this call. A
     * {@code startAt} that is a catch-up's position, a {@code GlobalCheckpoint} or a {@code CatchupTimeCheckpoint},
     * resumes from the position the subscription had read to as well, since the change stream can't open at either and
     * opening it at the present would skip what was written while the subscription was paused. So does a dynamic
     * {@code startAt} each time it answers one of them.
     * <p>
     * The function of a dynamic {@code startAt} runs on a thread of this model's own, and this method returns before the
     * function answers, so a function that blocks holds up neither the caller nor the model's other subscriptions.
     * {@link Subscription#waitUntilStarted()} completes once the change stream has opened at the position it answered.
     * The function doesn't see the caller's thread-locals, such as the MDC.
     *
     * @throws IllegalArgumentException If this model can't open a change stream at {@code startAt}.
     */
    @Override
    public Subscription resumeSubscription(String subscriptionId, StartAt startAtWithEvidence) {
        requireNonNull(startAtWithEvidence, StartAt.class.getSimpleName() + " cannot be null");
        GoverningCheckpoint.Decoded decoded = GoverningCheckpoint.decode(startAtWithEvidence, subscriptionId);
        StartAt startAt = decoded.startAt();
        MongoCommons.checkStartPosition(startAt, new SubscriptionModelContext(ReactorMongoSubscriptionModel.class));
        // Before the monitor, since both this and the log line below can call the checkpoint's own asString()
        boolean atACatchupPosition = MongoCommons.isCatchupPosition(startAt);
        RunStart runStart;
        synchronized (this) {
            if (shutdown) {
                throw new SubscriptionModelShutdownException(ReactorMongoSubscriptionModel.class.getSimpleName() + " is shutdown");
            }
            requireKnown(subscriptionId);
            if (isRunning(subscriptionId)) {
                throw new SubscriptionAlreadyRunningException(subscriptionId);
            }
            InternalSubscription paused = pausedSubscriptions.remove(subscriptionId);
            // A run that ends frees its id without the monitor, so the id can be gone by now
            if (paused == null) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
            running = true;
            if (atACatchupPosition) {
                // As resumeSubscription(id) resumes it, sharing the position a step of the paused run that is still
                // under way moves
                runStart = startRun(paused);
            } else {
                // A position of its own, since a step of the paused run that is still under way can move the old one
                AtomicReference<Present> presentAt = new AtomicReference<>(presentNow());
                InternalSubscription repositioned = new InternalSubscription(subscriptionId, paused.filter, new AtomicReference<>(repositioned(subscriptionId, startAt, paused, presentAt)), presentAt, paused.opened, paused.refusedResumeTokens, paused.subscribe, paused.action);
                // The evidence the new position came with, and none for a position a caller chose, see ADR 192
                repositioned.acknowledged.set(acknowledgedFor(subscriptionId, decoded));
                runStart = startRun(repositioned);
            }
        }
        if (atACatchupPosition) {
            logResumingFromItsOwnPosition(subscriptionId, startAt);
        }
        return launch(runStart);
    }

    // startAt, or for a dynamic one a function that answers the position the paused subscription read to whenever
    // startAt answers a catch-up's position. presentAt is then the present that position was made with, so a
    // subscription paused before its change stream opened doesn't skip what was written during the pause. Reads the
    // position before the present, since a restart sets the present first
    private StartAt repositioned(String subscriptionId, StartAt startAt, InternalSubscription paused, AtomicReference<Present> presentAt) {
        if (!startAt.isDynamic()) {
            return startAt;
        }
        Present resumedAt = presentAt.get();
        return StartAt.dynamic(ctx -> {
            StartAt answered = startAt.get(ctx);
            if (MongoCommons.isCatchupPosition(answered)) {
                logResumingFromItsOwnPosition(subscriptionId, answered);                // Answered before the present is read, since a paused position that is itself a resume at a dynamic
                // position sets the present it was made with when it answers
                StartAt readTo = paused.currentStartAt.get().get(ctx);
                presentAt.set(paused.presentAt.get());
                return readTo;
            }
            presentAt.set(resumedAt);
            return answered;
        });
    }

    private static void logResumingFromItsOwnPosition(String subscriptionId, StartAt catchupPosition) {
        log.info("Subscription {} resumes from its own position rather than at {}, which is not a change stream position. Events that checkpoint already covers can be delivered again.",
                subscriptionId, catchupPosition);
    }

    /**
     * {@inheritDoc}
     * <p>
     * The {@code waitUntilStarted()} of a subscription cancelled while it was starting fails with an
     * {@link IllegalStateException}, since nothing can start it any more. One that was paused before it started,
     * or subscribed to while the model was stopped, never completes.
     */
    @Override
    public Mono<Void> cancelSubscription(String subscriptionId) {
        Run run = null;
        synchronized (this) {
            InternalSubscription internalSubscription = runningSubscriptions.remove(subscriptionId);
            if (internalSubscription != null) {
                run = internalSubscription.run;
                internalSubscription.run = null;
                if (run != null) {
                    run.detach();
                }
                startPositionCalls.remove(internalSubscription.subscribe);
            }
            InternalSubscription pausedSubscription = pausedSubscriptions.remove(subscriptionId);
            if (pausedSubscription != null) {
                startPositionCalls.remove(pausedSubscription.subscribe);
            }
        }
        if (run != null && run.close()) {
            run.failedToStart(new IllegalStateException("Subscription " + subscriptionId + " was cancelled before it started."));
        }
        return Mono.empty();
    }

    /**
     * {@inheritDoc}
     * <p>
     * The {@code waitUntilStarted()} of a subscription that was starting when the model was shut down fails with a
     * {@link SubscriptionModelShutdownException}. One that was paused before it started, or subscribed to while the model
     * was stopped, never completes.
     */
    @PreDestroy
    @Override
    public void shutdown() {
        List<Run> runs = new ArrayList<>();
        synchronized (this) {
            shutdown = true;
            running = false;
            runningSubscriptions.values().forEach(internalSubscription -> {
                if (internalSubscription.run != null) {
                    runs.add(internalSubscription.run);
                    internalSubscription.run.detach();
                    internalSubscription.run = null;
                }
            });
            runningSubscriptions.clear();
            pausedSubscriptions.clear();
        }
        runs.forEach(run -> {
            if (run.close()) {
                run.failedToStart(new SubscriptionModelShutdownException(ReactorMongoSubscriptionModel.class.getSimpleName() + " was shut down before the subscription started"));
            }
        });
    }

    @Override
    public void stop() {
        List<@Nullable Run> runs = new ArrayList<>();
        synchronized (this) {
            if (shutdown) {
                return;
            }
            running = false;
            // Snapshot the keys before iterating: pause moves each id from runningSubscriptions to pausedSubscriptions
            // as it goes, and forEach over a map that its own callback mutates can visit an entry that has already
            // moved, or miss one that has not. Mirrors ReactorDurableSubscriptionModel.
            new ArrayList<>(runningSubscriptions.keySet()).forEach(subscriptionId -> runs.add(pause(subscriptionId)));
        }
        runs.forEach(ReactorMongoSubscriptionModel::closeOutsideTheMonitor);
    }

    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        List<RunStart> runStarts = new ArrayList<>();
        synchronized (this) {
            if (shutdown) {
                return;
            }
            running = true;
            if (resumeSubscriptionsAutomatically) {
                // Same snapshot reasoning as stop(): starting a run moves each id out of pausedSubscriptions as it
                // goes, so iterating the live map here would be exposed to the same hazard.
                new ArrayList<>(pausedSubscriptions.keySet()).forEach(subscriptionId -> {
                    InternalSubscription internalSubscription = pausedSubscriptions.remove(subscriptionId);
                    if (internalSubscription != null) {
                        runStarts.add(startRun(internalSubscription));
                    }
                });
            }
        }
        runStarts.forEach(this::launch);
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        return !shutdown && runningSubscriptions.containsKey(subscriptionId);
    }

    @Override
    public boolean isPaused(String subscriptionId) {
        return !shutdown && pausedSubscriptions.containsKey(subscriptionId);
    }

    /**
     * Internal, not part of the public API, see {@link NativeRuns#latestRun(String)}. Synchronized for the same reason
     * as {@link #subscriptionIds()}, since a pause moves the subscription between the two maps.
     */
    @Override
    public synchronized @Nullable NativeRun latestRun(String subscriptionId) {
        InternalSubscription internalSubscription = runningSubscriptions.get(subscriptionId);
        if (internalSubscription == null) {
            internalSubscription = pausedSubscriptions.get(subscriptionId);
        }
        return shutdown || internalSubscription == null ? null : internalSubscription.latestRun;
    }

    /**
     * Internal, not part of the public API, see {@link NativeRuns#pauseRun(String, NativeRun)}. Pauses as
     * {@link #pauseSubscription(String)} does, with the run checked under the same monitor.
     */
    @Override
    public boolean pauseRun(String subscriptionId, NativeRun run) {
        Run paused;
        synchronized (this) {
            InternalSubscription internalSubscription = runningSubscriptions.get(subscriptionId);
            if (shutdown || internalSubscription == null || internalSubscription.latestRun != run) {
                return false;
            }
            paused = pause(subscriptionId);
        }
        closeOutsideTheMonitor(paused);
        return true;
    }

    private boolean isKnown(String subscriptionId) {
        return runningSubscriptions.containsKey(subscriptionId) || pausedSubscriptions.containsKey(subscriptionId);
    }

    // Separates "no such subscription here" from "wrong state for this call", which a caller holding several models
    // needs in order to tell "keep looking" from "this is the owner and the answer is no".
    private void requireKnown(String subscriptionId) {
        if (!isKnown(subscriptionId)) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
    }

    /**
     * Synchronized because a subscription moves between the two maps in two steps, so an unsynchronized reader can
     * land between them and miss an id that exists. It also keeps a caller from seeing the ids of a model that
     * {@link #shutdown()} has already flagged as shut down but not yet cleared.
     */
    @Override
    public synchronized Set<String> subscriptionIds() {
        return Stream.concat(runningSubscriptions.keySet().stream(), pausedSubscriptions.keySet().stream())
                .collect(Collectors.toUnmodifiableSet());
    }

    private static final class InternalSubscription {
        final String subscriptionId;
        final AtomicReference<Present> presentAt;
        final @Nullable SubscriptionFilter filter;
        final AtomicReference<StartAt> currentStartAt;
        // Whether any run of the subscription has opened its change stream, which a refused position asks. On the driver's
        // cursor that's the cursor answering, on Spring's changeStream the first document it reads, since the subscribe
        // says nothing about whether the server accepted the position
        final AtomicBoolean opened;
        // Where a run on Spring's changeStream recorded the dynamic position it opened at, until a document is read
        final AtomicReference<@Nullable OpenedAt> recordedUntilRead = new AtomicReference<>();
        // Shared by every run of the subscription, a resume at a position of its own included
        final RefusedResumeTokens refusedResumeTokens;
        // Stands for the subscribe, and is shared by every run of it, a resume at a position of its own included, so each
        // run asks a dynamic start position only once the call of the one before has returned, see startPositionCalls. A
        // subscribe of the id after a cancel gets a new one.
        final Object subscribe;
        final Function<CloudEvent, Mono<Void>> action;
        // The events a catch-up acknowledged that the change stream is still to deliver again from currentStartAt, see
        // ADR 192. Moves together with currentStartAt, inside a step, so the two always make one pair.
        final AtomicReference<@Nullable AcknowledgedEvents> acknowledged = new AtomicReference<>();
        // The position a restart after lost history put in currentStartAt, and then the one it was pinned to, until the
        // listeners have stored where it opens. Kept here and not with the run, so a pause and a plain resume before the store still store it. A
        // resume at a position of its own starts a subscription without one
        final AtomicReference<@Nullable StartAt> restartPendingAt = new AtomicReference<>();
        // The run that reads for the subscription while it's running. Written only while holding the model's monitor.
        // A run that ends compares itself to it without the monitor.
        volatile @Nullable Run run;
        // The run started last for the subscription, which a pause keeps. Written only while holding the model's monitor.
        volatile @Nullable Run latestRun;

        private InternalSubscription(String subscriptionId, @Nullable SubscriptionFilter filter, AtomicReference<StartAt> currentStartAt, AtomicReference<Present> presentAt, AtomicBoolean opened,
                                     RefusedResumeTokens refusedResumeTokens, Object subscribe, Function<CloudEvent, Mono<Void>> action) {
            this.subscriptionId = subscriptionId;
            this.presentAt = presentAt;
            this.filter = filter;
            this.currentStartAt = currentStartAt;
            this.opened = opened;
            this.refusedResumeTokens = refusedResumeTokens;
            this.subscribe = subscribe;
            this.action = action;
        }

        // Not for a run a pause has closed, whose reads go on until the subscribe that started it has returned. Records
        // where the run opened, so opening again doesn't ask a dynamic position again. Holds the run's lock, so a pause
        // closes the run either before the record and the flag or after both, and a resume never finds the check ended
        // with the dynamic position still in place
        void changeStreamOpened(Run run) {
            synchronized (run) {
                if (run.notClosed()) {
                    OpenedAt openedAt = run.openedAt();
                    if (openedAt != null) {
                        MongoCommons.recordWhereItOpened(openedAt, (expected, next) -> run.compareAndMove(currentStartAt, expected, next));
                    }
                    opened.set(true);
                }
            }
        }
    }

    private record RunStart(InternalSubscription internalSubscription, Run run, Mono<Void> earlierRunsEnded) {
    }

    /**
     * The tokens seen during one wait for a batch. The driver asks MongoDB for more within the same wait only after a
     * batch came back with no event for the subscription, and the batch that ends the wait comes last. So a token that
     * a later look during the same wait finds replaced came with a batch that had no event, and the action has
     * completed for every event before it. The token of the batch that ends the wait is never confirmed, since that
     * batch's events haven't been handled yet.
     * <p>
     * The driver decodes a token of its own from every reply, so a look tells a new reply from the one before by the
     * instance it reads, even when MongoDB sent the same token again. A token is confirmed once per value.
     * <p>
     * Used by one wait at a time, one look after the other.
     */
    static final class TokenWatch {
        private @Nullable BsonDocument seen;
        private @Nullable BsonDocument confirmed;

        /**
         * @param token The token the driver's cursor holds now, or {@code null} when there is none to read.
         * @return The token this look confirms, or {@code null} when it confirms none.
         */
        @Nullable BsonDocument confirmed(@Nullable BsonDocument token) {
            if (token == null) {
                return null;
            }
            BsonDocument previous = seen;
            seen = token;
            if (previous == null || previous == token || previous.equals(confirmed)) {
                return null;
            }
            confirmed = previous;
            return previous;
        }
    }

    /**
     * The reads of one subscription from subscribe, resume or start until a pause, a cancel, a shutdown, or an error
     * the model doesn't restart on. Each thing the run does for the subscription between two reads is a step, such as
     * asking the quiet position listeners, calling the action, or handing over a quiet position. A step starts only while the
     * run is open, and the position moves only while the run is open or a step is under way. The run has ended once it
     * is closed and no step is under way, and the next run for the subscription reads nothing before that.
     * <p>
     * The monitor of the run is held while {@code open}, {@code stepsUnderWay} and {@code hasEnded} change, and while
     * {@code move} and {@code compareAndMove} set the position of the subscription. {@code changeStreamOpened} of the
     * subscription also holds it from the check that the run is open until it has recorded where the run opened, so a
     * pause closes the run before that or after it. {@code whileOpen} holds it while a change stream records, gives
     * back or clears its opening, and while a read records where the run opened and clears the opening, for the same
     * reason. {@code openedAt} is volatile and set without it, and {@code reads} is a swap that needs none. No code of
     * the caller runs while it's held, apart from the {@code asString()} of a {@code Checkpoint} class of its own that
     * a dynamic position answered, which recording where the run opened reads.
     */
    static final class Run implements NativeRun {
        private final Sinks.Empty<Void> started = Sinks.empty();
        private final Sinks.Empty<Void> ended = Sinks.empty();
        private final Disposable.Swap reads = Disposables.swap();
        private boolean open = true;
        private boolean detached;
        private int stepsUnderWay;
        private boolean hasEnded;
        private volatile @Nullable OpenedAt openedAt;
        private volatile @Nullable HistoryLostException historyLost;
        private volatile boolean markedStarted;

        // A lost history the run ended on is reported ahead of a start signalled before it
        Mono<Void> started() {
            return Mono.defer(() -> {
                HistoryLostException lost = historyLost;
                return lost == null ? started.asMono() : Mono.error(lost);
            });
        }

        Mono<Void> ended() {
            return ended.asMono();
        }

        // False once the model detached the run from its subscription, under the model's monitor, which a pause, a
        // cancel and a shutdown do before they close the run outside it
        @Override
        public synchronized boolean isOpen() {
            return open && !detached;
        }

        synchronized void detach() {
            detached = true;
        }

        private synchronized boolean notClosed() {
            return open;
        }

        // Runs the change while holding the monitor, and only while the run is open
        void whileOpen(Runnable change) {
            synchronized (this) {
                if (open) {
                    change.run();
                }
            }
        }

        // Counts the run as started. Not for a run a pause or a cancel closed first, since that subscription has to be
        // resumed or subscribed again before it reads
        void markStarted() {
            if (notClosed()) {
                markedStarted = true;
                started.tryEmitEmpty();
            }
        }

        boolean markedStarted() {
            return markedStarted;
        }

        // Where the run last opened the change stream
        void openedAt(OpenedAt openedAt) {
            this.openedAt = openedAt;
        }

        @Nullable OpenedAt openedAt() {
            return openedAt;
        }

        void failedToStart(Throwable throwable) {
            started.tryEmitError(throwable);
        }

        // Kept before the start fails, so a wait that the failure ends also finds it kept
        void endedOn(Throwable throwable) {
            if (throwable instanceof HistoryLostException lost) {
                historyLost = lost;
            }
            failedToStart(throwable);
        }

        // Disposed straight away when the run was closed before it was subscribed to
        void readWith(Disposable disposable) {
            reads.update(disposable);
        }

        // True for the call that closed it, which is the one that says how the start ended
        boolean close() {
            boolean wasOpen;
            synchronized (this) {
                wasOpen = open;
                open = false;
            }
            // Cancels a step under way, whose end then counts it out
            reads.dispose();
            endIfIdle();
            return wasOpen;
        }

        <T> Mono<T> step(Supplier<Mono<T>> work) {
            return Mono.defer(() -> {
                if (!startStep()) {
                    // Closed, and the reads are being disposed
                    return Mono.never();
                }
                AtomicBoolean stepEnded = new AtomicBoolean();
                Runnable endStep = () -> {
                    if (stepEnded.compareAndSet(false, true)) {
                        endStep();
                    }
                };
                // doOnTerminate ends the step before its error or completion reaches the retry of the reads, so a
                // restart starts no step while this one is under way. doFinally ends it after a cancel has reached the work.
                return Mono.defer(work).doOnTerminate(endStep).doFinally(__ -> endStep.run());
            });
        }

        void move(AtomicReference<StartAt> position, StartAt next) {
            synchronized (this) {
                if (open || stepsUnderWay > 0) {
                    position.set(next);
                }
            }
        }

        // A run that may no longer move the position answers true, since nothing it opens delivers anything
        boolean compareAndMove(AtomicReference<StartAt> position, StartAt expected, StartAt next) {
            synchronized (this) {
                return !(open || stepsUnderWay > 0) || position.compareAndSet(expected, next);
            }
        }

        private synchronized boolean startStep() {
            if (!open) {
                return false;
            }
            stepsUnderWay++;
            return true;
        }

        private void endStep() {
            synchronized (this) {
                stepsUnderWay--;
            }
            endIfIdle();
        }

        private void endIfIdle() {
            synchronized (this) {
                if (open || stepsUnderWay > 0 || hasEnded) {
                    return;
                }
                hasEnded = true;
            }
            ended.tryEmitEmpty();
        }
    }

    // A call counted in outstandingStartPositionCalls. The thread that calls the function gives it back once the
    // function returns or throws, and a run that ends before that thread calls the function gives it back instead.
    private static final class StartPositionCall {
        private final ConcurrentMap<String, Integer> outstanding;
        private final String subscriptionId;
        private final AtomicBoolean decided = new AtomicBoolean();

        private StartPositionCall(ConcurrentMap<String, Integer> outstanding, String subscriptionId) {
            this.outstanding = outstanding;
            this.subscriptionId = subscriptionId;
        }

        // Null while START_POSITION_CALLS_PER_ID calls of the id are outstanding
        private static @Nullable StartPositionCall take(ConcurrentMap<String, Integer> outstanding, String subscriptionId) {
            AtomicBoolean taken = new AtomicBoolean();
            outstanding.compute(subscriptionId, (id, calls) -> {
                if (calls != null && calls >= START_POSITION_CALLS_PER_ID) {
                    return calls;
                }
                taken.set(true);
                return calls == null ? 1 : calls + 1;
            });
            return taken.get() ? new StartPositionCall(outstanding, subscriptionId) : null;
        }

        // False once a run that ended gave the call back, and the function is then not called
        private boolean begin() {
            return decided.compareAndSet(false, true);
        }

        private void giveBackUnlessBegun() {
            if (decided.compareAndSet(false, true)) {
                giveBack();
            }
        }

        private void giveBack() {
            outstanding.computeIfPresent(subscriptionId, (id, calls) -> calls == 1 ? null : calls - 1);
        }
    }

    // Only ever on its way from refusedOrItself, or from a resume token MongoDB refused with no time to read, to the retry
    // that stops on it, and the subscriber gets the refusal
    private static final class StartPositionRefused extends RuntimeException {
        private final UnsupportedStartAtException refusal;

        private StartPositionRefused(UnsupportedStartAtException refusal) {
            super(refusal);
            this.refusal = refusal;
        }
    }

    // Only ever on its way from a change stream MongoDB refused a resume token for to the retry, whose opening selects
    // the token and opens at fallBackTo. firstRefusal is whether this refusal recorded the token
    private static final class ResumeTokenRefused extends RuntimeException {
        private final BsonDocument resumeToken;
        private final BsonTimestamp fallBackTo;
        private final boolean firstRefusal;

        private ResumeTokenRefused(BsonDocument resumeToken, BsonTimestamp fallBackTo, boolean firstRefusal, Throwable cause) {
            super(cause);
            this.resumeToken = resumeToken;
            this.fallBackTo = fallBackTo;
            this.firstRefusal = firstRefusal;
        }
    }

    // The latest opening of one change stream, and whether it has read a document or reached a position other than the
    // resume token it opened at since, after which a 280 isn't about that token. Each Flux that opens change streams
    // has its own, so nothing another run does changes it
    private static final class Opening {
        private volatile @Nullable OpenedAt openedAt;
        private volatile boolean readSinceOpened;
        private volatile @Nullable Checkpoint openedFrom;
        private volatile @Nullable Checkpoint pinnedAtPresent;
        // What the change stream's own cursor last failed with, so a 280 that a listener, an action or a position
        // function threw is never taken for MongoDB refusing the resume token
        private volatile @Nullable Throwable raisedByCursor;

        void raisedByCursor(Throwable throwable) {
            raisedByCursor = throwable;
        }

        // A 286 says this change stream lost its history only when its own cursor raised it, since a listener, an
        // action or a checkpoint write can throw one about another change stream
        boolean lostItsHistory(Throwable throwable) {
            return throwable == raisedByCursor && isChangeStreamHistoryLost(throwable);
        }

        void opened(OpenedAt openedAt) {
            this.openedAt = openedAt;
            readSinceOpened = false;
        }

        // Called by each opening as it starts, and not by the restore after a failed one. A position that an opening
        // at the present recorded names no start, however often the stream is reopened from it. A refused token in
        // the position asked for makes the stream open at the token's time, and the position asked for is still kept
        void startedFrom(OpenedAt openedAt, boolean atThePresent) {
            Checkpoint from = openedAt.openingPosition() instanceof StartAt.StartAtCheckpoint position ? position.checkpoint : null;
            if (atThePresent) {
                pinnedAtPresent = from;
            }
            openedFrom = from == pinnedAtPresent ? null : from;
        }

        // The start the latest opening named, or null when it started at the present
        @Nullable Checkpoint openedFrom() {
            return openedFrom;
        }

        void read() {
            readSinceOpened = true;
        }

        // The bound of the resume token MongoDB refused when throwable is its refusal of the token this opening sent,
        // judged as refusedResumeTokenOrItself does, and null for anything else or a token with no time to read. Outside
        // any lock, since it walks the causes of throwable
        @Nullable RefusalBound refusalBound(Throwable throwable) {
            BsonDocument token = throwable == raisedByCursor ? MongoCommons.refusedResumeToken(throwable, openedAt, readSinceOpened) : null;
            BsonTimestamp time = token == null ? null : MongoCommons.clusterTimeOf(token);
            return time == null ? null : new RefusalBound(time, token);
        }

        // Where the driver's cursor refused the token before it returned a cursor, the position the run tracked is still the
        // dynamic one, since changeStreamOpened records where the run opened only once the cursor is there. Puts the bound on
        // it, through the run's compare and move, so a run that no longer owns the subscription writes nothing. A token
        // refused later finds the tracked position already fixed at the token, which opens at its time
        void boundTrackedPosition(Throwable throwable, BiPredicate<StartAt, StartAt> compareAndMove) {
            RefusalBound bound = refusalBound(throwable);
            OpenedAt at = openedAt;
            if (bound != null && at != null && at.tracked().isDynamic()) {
                compareAndMove.test(at.tracked(), bound.applyTo(at.tracked()));
            }
        }
        void reached(BsonDocument position) {
            OpenedAt current = openedAt;
            if (current == null || !position.equals(current.resumeToken())) {
                readSinceOpened = true;
            }
        }

        // Outside any lock, since walking the causes of throwable and building an exception can run the caller's code.
        // When MongoDB refused with 280 the resume token this opening sent before it read anything, records the token in
        // refused and returns a ResumeTokenRefused for the retry, or a StartPositionRefused, which stops the
        // subscription, for a token with no time to read. Anything else returns throwable as it is
        Throwable refusedResumeTokenOrItself(@Nullable String subscriptionId, Throwable throwable, RefusedResumeTokens refused) {
            BsonDocument resumeToken = throwable == raisedByCursor ? MongoCommons.refusedResumeToken(throwable, openedAt, readSinceOpened) : null;
            if (resumeToken == null) {
                return throwable;
            }
            BsonTimestamp fallBackTo = MongoCommons.clusterTimeOf(resumeToken);
            if (fallBackTo == null) {
                UnsupportedStartAtException refusal = new UnsupportedStartAtException(StartAt.checkpoint(new MongoResumeTokenCheckpoint(resumeToken)),
                        MongoCommons.unreadableResumeTokenRefusedMessage(subscriptionId, resumeToken));
                refusal.initCause(throwable);
                return new StartPositionRefused(refusal);
            }
            return new ResumeTokenRefused(resumeToken, fallBackTo, refused.add(resumeToken, fallBackTo), throwable);
        }
    }

    // What MongoDB's refusal of a resume token says about where the retry may open: never later than the token's cluster time,
    // or the event that made it refuse is skipped. One rule for every path that opens a change stream, the driver's cursor and
    // Spring's changeStream alike: wherever a 280 for the token an opening sent is recorded, the run puts the bound on the
    // position it tracks, through its own compare and move. The bound belongs to that position, so a document read, a position
    // the caller picks with resumeSubscription(id, startAt) or a run that no longer owns the subscription never carries or
    // writes one
    private record RefusalBound(BsonTimestamp time, BsonDocument token) {
        StartAt applyTo(StartAt tracked) {
            return MongoCommons.boundedByRefusedToken(tracked, time, token);
        }
    }

    private static final class NoServerClockException extends IllegalStateException {
        private NoServerClockException(Document reply) {
            super("The reply to " + MongoCommons.SERVER_CLOCK_COMMAND.toJson() + " has no localTime, so there is no way to tell where the present was. Reply was: " + reply.toJson());
        }
    }
}

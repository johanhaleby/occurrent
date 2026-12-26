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

package org.occurrent.subscription.mongodb.blocking.changestream.internal;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoInterruptedException;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import io.cloudevents.CloudEvent;
import org.bson.BsonDocument;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.retry.AttemptNotMade;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.Dynamic;
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.StartPositionLostException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions.HistoryLossListener;
import org.occurrent.subscription.api.blocking.QuietPositionReportingSubscriptions.QuietPositionListener;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions.StartRefusalListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.internal.StartRefusalListeners;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCloudEventsToJsonDeserializer;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.subscription.mongodb.internal.MongoCommons.OpenedAt;
import org.occurrent.subscription.mongodb.internal.MongoCommons.RefusedResumeTokens;
import org.slf4j.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.WeakHashMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.occurrent.retry.internal.RetryExecution.executeWithRetry;

/**
 * The subscriptions of a blocking MongoDB subscription model, each read from its own change stream cursor on a thread
 * of the model's executor. {@code NativeMongoSubscriptionModel} and {@code SpringMongoSubscriptionModel} both keep
 * their subscriptions here, so a subscription is registered, opened, restarted, paused, resumed and cancelled the same
 * way in both.
 * <p>
 * Every method that changes which subscriptions are known is called with the model's monitor held, the one
 * {@link #ChangeStreamSubscriptions the constructor} is given, except {@link #subscribe}, {@link #resumeSubscription},
 * {@link #start(boolean)}, {@link #stop()} and {@link #shutdown()}, which take it themselves. A subscribe builds the
 * pipeline and checks the start position before it takes the monitor, since both can call the caller's own code. A
 * subscribe, a resume and a start hand the run to the executor after they let go of it, since an executor that runs a
 * task on the thread that hands it over runs the whole change stream there. A start, a stop and a shutdown resume,
 * pause and cancel through this class's own methods rather than the model's, so they call no override of the model's
 * methods with the monitor held. The threads that read the change streams take it only when a history
 * is lost and when a restart or a resume at the present gets no position, to see whether the run still holds the
 * subscription and to pause one a listener takes over or one held without a position, and wait for no action while
 * they hold it. Nothing waits for an action to return, or for the executor to shut down, while it holds the monitor
 * or a lock of this class, since a virtual thread that waits in a monitor keeps its carrier thread on JDK 21 to 23. So
 * a pause returns the wait for the running action to the model, which runs it once it has let go of its monitor. A
 * pause and a cancel return the close of the cursor to the model the same way, since a close waits for the server,
 * and a stop, a shutdown and a run that pauses itself close their cursors once they have let go of the monitor.
 */
@NullMarked
public final class ChangeStreamSubscriptions {

    /**
     * What this class asks of the subscription model whose subscriptions it keeps.
     */
    public interface Model {
        /**
         * Returns the change stream of the event collection for {@code pipeline}, not yet opened.
         */
        ChangeStreamIterable<Document> watch(List<Bson> pipeline);

        /**
         * Runs {@code command} against the database of the event collection and returns the reply.
         */
        Document runCommand(Document command);

        /**
         * Runs {@code task} on the executor that reads the change streams.
         */
        void execute(Runnable task);

        /**
         * Whether the executor no longer accepts tasks. Answers {@code false} for an executor the model can't ask,
         * so a resume such an executor rejects after it was shut down is handed to it again, with a warning every
         * ten seconds, until the subscription is paused or cancelled or the model shuts down.
         */
        boolean executorIsShutDown();

        /**
         * Called once when the model shuts down, after every subscription is cancelled.
         */
        void shutdownExecutor();

        /**
         * Returns the handle the model gives its caller for a subscription whose change stream has opened once
         * {@code started} is released. {@code startFailure} answers what the start failed with, when it failed for good
         * rather than opened. It holds the failure before {@code started} is released, so a timed wait that runs out can
         * read it too.
         */
        Subscription subscription(String subscriptionId, CountDownLatch started, Supplier<@Nullable RuntimeException> startFailure);
    }

    private final Object monitor;
    private final Model model;
    private final Class<?> modelClass;
    private final Logger log;
    // Each subscription's run and whether it is paused, in one entry, so a pause or a resume changes it in one write.
    // isRunning(..) and isPaused(..) read it without the model's monitor and find the subscription running or paused
    private final ConcurrentMap<String, Held> held = new ConcurrentHashMap<>();
    // The ids a subscribe has claimed and not registered yet, each with the claim of that subscribe. Changed under the
    // model's monitor. A cancel or a shutdown removes the claim, and the subscribe then registers nothing
    private final ConcurrentMap<String, Object> claimed = new ConcurrentHashMap<>();
    // The run each handle a resume returned stands for, so hasStoppedOpening(..) answers for that run rather than for
    // whichever run the subscription has now. Weak, so an entry goes once nobody holds its handle
    private final Map<Subscription, InternalSubscription> resumedRuns = Collections.synchronizedMap(new WeakHashMap<>());
    private final List<HistoryLossListener> historyLossListeners = new CopyOnWriteArrayList<>();
    private final List<QuietPositionListener> quietPositionListeners = new CopyOnWriteArrayList<>();
    private final List<StartRefusalListener> startRefusalListeners = new CopyOnWriteArrayList<>();
    private final TimeRepresentation timeRepresentation;
    private final RetryStrategy retryStrategy;
    private final boolean restartSubscriptionsOnChangeStreamHistoryLost;
    private final @Nullable Integer batchSize;
    private final @Nullable Duration maxAwaitTime;

    private volatile boolean shutdown = false;
    // Released once the first shutdown has closed its cursors and shut the executor down, also when that throws. A later
    // shutdown waits for it without the monitor, so it returns only then, as when the first one closed with the monitor
    // held
    private final CountDownLatch firstShutdownDone = new CountDownLatch(1);
    // The cursor closes a cancel, a pause or a stop runs once it has let go of the monitor. Each is added under the
    // monitor where its run is marked closed, so a shutdown that takes the monitor afterwards waits for it before it
    // returns
    private final Set<PendingClose> pendingCloses = ConcurrentHashMap.newKeySet();
    // Whether the model reaches MongoDB through a mongos, unknown until a run first opens at a position of the past
    private volatile @Nullable Boolean throughAMongos;
    private volatile boolean running;

    private static final Duration WAIT_FOR_A_RUNNING_ACTION = Duration.ofSeconds(1);
    // How often a resume the executor rejected is handed to it again. It warns on every fifth rejection, which is every
    // ten seconds once the backoff has reached two
    private static final RetryStrategy.Retry HAND_TO_THE_EXECUTOR_AGAIN = RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0);
    private static final int REJECTIONS_BETWEEN_WARNINGS = 5;
    // How long a run waits for a stuck action call before it warns again that it still waits. Doubled after each
    // warning up to the longest, so an operator sees the wait soon and a wait of hours logs a line every ten minutes
    private static final Duration FIRST_STILL_WAITING_WARNING_AFTER = Duration.ofSeconds(10);
    private static final Duration LONGEST_BETWEEN_STILL_WAITING_WARNINGS = Duration.ofMinutes(10);

    private final Predicate<Throwable> NOT_SHUTDOWN = __ -> !shutdown;
    // A refused checkpoint write must never be retried, on either retry loop below. The call sites already pass
    // their own predicate, which RetryExecution combines with the strategy's own.
    private static final Predicate<Throwable> NOT_A_REFUSED_CHECKPOINT_WRITE = e -> !(e instanceof CheckpointWriteConditionNotFulfilledException);
    private final Predicate<Throwable> RETRYABLE = NOT_SHUTDOWN.and(NOT_A_REFUSED_CHECKPOINT_WRITE);

    /**
     * @param monitor    The monitor the model holds when it calls a method that changes which subscriptions are known
     * @param model      What this class asks of the model
     * @param modelClass The model's class, which a dynamic start position is told it is resolved for
     * @param log        The model's logger
     * @param running    Whether the model starts out running. A subscription made while it doesn't is held paused.
     */
    public ChangeStreamSubscriptions(Object monitor, Model model, Class<?> modelClass, Logger log, TimeRepresentation timeRepresentation, RetryStrategy retryStrategy,
                                     boolean restartSubscriptionsOnChangeStreamHistoryLost, @Nullable Integer batchSize, @Nullable Duration maxAwaitTime, boolean running) {
        this.monitor = requireNonNull(monitor, "monitor cannot be null");
        this.model = requireNonNull(model, "model cannot be null");
        this.modelClass = requireNonNull(modelClass, "modelClass cannot be null");
        this.log = requireNonNull(log, "log cannot be null");
        this.timeRepresentation = requireNonNull(timeRepresentation, "Time representation cannot be null");
        this.retryStrategy = requireNonNull(retryStrategy, RetryStrategy.class.getSimpleName() + " cannot be null");
        this.restartSubscriptionsOnChangeStreamHistoryLost = restartSubscriptionsOnChangeStreamHistoryLost;
        this.batchSize = batchSize;
        this.maxAwaitTime = maxAwaitTime;
        this.running = running;
    }

    /**
     * Registers a subscription and opens its change stream, or holds it paused when {@code holdPaused} is true or the
     * model doesn't run.
     *
     * Claims the id under the model's monitor, builds the pipeline and checks the start position without it, takes the
     * monitor again while it registers the subscription, and hands the subscription to the executor without it. A
     * subscription held paused instead asks MongoDB for the present once without the monitor, so a start, a pause or a
     * cancel doesn't wait for that attempt. A second subscribe of a claimed id throws
     * {@link DuplicateSubscriptionIdException}. A cancel or a shutdown while the pipeline is built or the start position
     * is checked takes the claim away, and subscribe then registers nothing and returns the handle of a cancelled
     * subscription. A pause or a resume meanwhile finds no subscription under the id.
     *
     * @param pipeline Builds the pipeline of the change stream, and throws when the model can't apply the filter it
     *                 builds it from. Called without the monitor, after the id is claimed.
     */
    public Subscription subscribe(String subscriptionId, Supplier<List<Bson>> pipeline, StartAt startAt, Consumer<CloudEvent> action, boolean holdPaused) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(action, "Action cannot be null");
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        // Claimed first, so a duplicate id is refused before a filter or a start position the model can't apply, and a
        // cancel or a shutdown that comes while they are checked takes the claim away instead of finding nothing
        Object claim = new Object();
        synchronized (monitor) {
            requireFree(subscriptionId);
            claimed.put(subscriptionId, claim);
        }
        List<Bson> changeStreamPipeline;
        try {
            // Built here rather than on the executor thread, so a filter the model cannot apply is refused to the caller
            // instead of failing where nobody is listening. Without the monitor, since a filter stage can be the
            // caller's own Bson
            changeStreamPipeline = pipeline.get();
            // The start position for the same reason. A checkpoint the model cannot parse would fail on the executor
            // thread, where the retry wrapper throws it again forever and the caller holds a subscription whose latch
            // never counts down. A dynamic position is a no-op in there, for a reason checkStartPosition documents.
            // Without the monitor, since both call the checkpoint's own asString()
            MongoCommons.checkStartPosition(startAt, subscriptionModelContext());
            MongoCommons.refuseCatchupPosition(startAt);
        } catch (Throwable e) {
            // Throwable, since a checkpoint written in Kotlin can throw a checked exception that nothing here declares
            synchronized (monitor) {
                claimed.remove(subscriptionId, claim);
            }
            throw e;
        }

        InternalSubscription internalSubscription;
        boolean heldPaused;
        boolean cancelledWhileChecked;
        synchronized (monitor) {
            heldPaused = !running || holdPaused;
            cancelledWhileChecked = !claimed.remove(subscriptionId, claim);
            internalSubscription = cancelledWhileChecked
                    ? newRun(subscriptionId, changeStreamPipeline, startAt, action, heldPaused)
                    : registered(subscriptionId, changeStreamPipeline, startAt, action, heldPaused);
        }
        if (cancelledWhileChecked) {
            // Never registered and never handed to the executor, so the caller gets the handle of a subscription that
            // was cancelled, as it would after a cancel that came right after the subscribe returned
            internalSubscription.cancel(subscriptionId).run();
        } else if (heldPaused) {
            askForThePresentOnce(subscriptionId, internalSubscription);
        } else {
            startSubscription(subscriptionId, internalSubscription);
        }
        // Follows every run of the subscription, so it answers true once start() or a resume opens the change stream of
        // one subscribed while the model was stopped, or paused before its change stream opened
        return model.subscription(subscriptionId, internalSubscription.firstStart.latch, failureOf(subscriptionId, internalSubscription));
    }

    // Called with the monitor held. An id another subscribe has claimed is refused too, as it would be once registered
    private void requireFree(String subscriptionId) {
        if (isKnown(subscriptionId) || claimed.containsKey(subscriptionId)) {
            throw new DuplicateSubscriptionIdException(subscriptionId);
        }
    }

    private InternalSubscription registered(String subscriptionId, List<Bson> changeStreamPipeline, StartAt startAt, Consumer<CloudEvent> action, boolean heldPaused) {
        requireFree(subscriptionId);
        if (shutdown || model.executorIsShutDown()) {
            throw new IllegalStateException("Cannot start subscription because the executor is shutdown or terminated.");
        }
        InternalSubscription internalSubscription = newRun(subscriptionId, changeStreamPipeline, startAt, action, heldPaused);
        // Known from here on rather than once its change stream opens, so a pause or a cancel reaches it while MongoDB
        // cannot be reached, and a wrapper asking which subscriptions the model runs gets the right answer. On a
        // running model a run that opens at the present asks for it first.
        // A subscription held paused opens nothing until start() or a resume does, like a subscription that stop() paused
        held.put(subscriptionId, heldPaused ? Held.paused(internalSubscription) : Held.running(internalSubscription));
        return internalSubscription;
    }

    private InternalSubscription newRun(String subscriptionId, List<Bson> changeStreamPipeline, StartAt startAt, Consumer<CloudEvent> action, boolean heldPaused) {
        FirstStart firstStart = new FirstStart();
        StartAt subscribedAt = MongoCommons.refusingCatchupPositionUntilOpened(ownInstanceOf(startAt), subscriptionId, firstStart::hasStarted);
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(subscribedAt);
        PresentAtSubscribe presentAtSubscribe = new PresentAtSubscribe(subscribedAt, log, (present, cancelled) -> recordThePresent(subscriptionId, currentStartAt, present, cancelled), heldPaused);
        return new InternalSubscription(log, currentStartAt, new RefusedResumeTokens(), action, changeStreamPipeline, presentAtSubscribe, firstStart, 0);
    }

    // Asks for the present once on the subscribing thread, so an event written after subscribe returns is delivered
    // once the change stream opens. Subscribe waits for that one attempt at most, and a failed attempt isn't asked
    // again, since an answer after subscribe returned would skip what was written in between. A start or a resume
    // meanwhile waits for the attempt rather than asking too.
    // A failed attempt at a fixed position, or an Error, is thrown to the caller of subscribe whatever a start, a
    // resume, a pause or a stop did meanwhile, and leaves nothing registered under the id for this subscription. A
    // later registration under the same id is left as it is. A failed attempt at a dynamic position is logged and
    // subscribe returns, since the position can resolve to a checkpoint that needs no present
    private void askForThePresentOnce(String subscriptionId, InternalSubscription internalSubscription) {
        PresentAtSubscribe present = internalSubscription.presentAtSubscribe;
        try {
            present.askedOnce(() -> pinThePresentUnlessStopped(internalSubscription.currentStartAt, present, present::isCancelled),
                    e -> log.warn("Asking MongoDB where the present is for subscription {} failed with {}: {}. It isn't asked again, and its start is refused if its dynamic position resolves to the present.", subscriptionId, e.getClass().getName(), e.getMessage(), e));
        } catch (RuntimeException | Error e) {
            Runnable close = () -> {
            };
            synchronized (monitor) {
                Held current = held.get(subscriptionId);
                if (current != null && current.run().presentAtSubscribe == present) {
                    close = cancelSubscription(subscriptionId);
                }
            }
            close.run();
            throw e;
        }
    }

    // A position of the subscription's own, so a resume given the very instance subscribe was given isn't taken for the
    // position the subscription was made with
    private static StartAt ownInstanceOf(StartAt startAt) {
        return switch (startAt) {
            case StartAt.Now ignored -> StartAt.now();
            case StartAt.Default ignored -> StartAt.subscriptionModelDefault();
            default -> startAt;
        };
    }

    private SubscriptionModelContext subscriptionModelContext() {
        return new SubscriptionModelContext(modelClass);
    }

    /**
     * Answers whether MongoDB still has the history back to {@code checkpoint}. A transient failure, such as a lost
     * connection, is retried with the model's retry strategy until it succeeds, the strategy gives up, the model shuts
     * down, {@code stillWanted} answers {@code false} or the thread is interrupted, and then it is thrown. The model
     * asks {@code stillWanted} during the backoff too, and again right before each new attempt, so once a cancel comes
     * while the retry strategy's listeners run, the failure is thrown without asking MongoDB again. An interrupt during
     * the backoff throws a {@code RuntimeException} that wraps the failure. A strategy that doesn't retry throws it at
     * once, and so does any other failure. Every failed attempt is logged at warn level, or at debug level once the model
     * shuts down. Lost history answers {@code false} and is never retried.
     */
    public boolean canResumeFrom(String collectionName, Checkpoint checkpoint, BooleanSupplier stillWanted) {
        return retriedWhileWanted("whether collection " + collectionName + " can resume from checkpoint " + checkpoint.asString(), stillWanted,
                () -> MongoCommons.canResumeFrom(collectionName, checkpoint, model::runCommand));
    }

    /**
     * Asks MongoDB for the position a subscription started now would open at, with {@code hostInfo}. A transient
     * failure, such as a lost connection, is retried with the model's retry strategy until it succeeds, the strategy
     * gives up, the model shuts down, {@code stillWanted} answers {@code false} or the thread is interrupted, and then it
     * is thrown, exactly as {@link #canResumeFrom(String, Checkpoint, BooleanSupplier)} does. Any other failure is
     * thrown at once, except a command the server refuses, which answers {@code null} because the server won't say,
     * as it does on a shared Atlas cluster.
     *
     * @param hostInfo asks the server for {@code hostInfo} and returns its reply
     * @param refusal  the driver's refusal inside a failure, when the failure is one, since a template wraps it
     * @return The operation time of the server, one increment on, or {@code null} when the server refuses the command
     */
    public @Nullable Checkpoint globalCheckpoint(BooleanSupplier stillWanted, Supplier<Document> hostInfo, Function<RuntimeException, @Nullable MongoCommandException> refusal) {
        try {
            // Increment by 1 to avoid clashing with an existing event, preventing duplicates in rare replay cases.
            return retriedWhileWanted("for the global checkpoint", stillWanted,
                    () -> new MongoOperationTimeCheckpoint(MongoCommons.getServerOperationTime(hostInfo.get(), 1)));
        } catch (RuntimeException e) {
            MongoCommandException refused = refusal.apply(e);
            if (refused == null || MongoCommons.isTransientFailure(e)) {
                throw e;
            }
            log.warn(MongoCommons.cannotFindGlobalCheckpointErrorMessage(refused));
            // Happens when the server prohibits "hostInfo" (e.g. shared Atlas clusters). Null is the contract's
            // answer for a problem this model cannot resolve.
            return null;
        }
    }

    // Asks MongoDB through call, as often as the retry strategy allows while the failure is transient and the call is
    // still wanted. A failure that is thrown at once is logged without its stack trace, since the caller has it
    private <T extends @Nullable Object> T retriedWhileWanted(String what, BooleanSupplier stillWanted, Supplier<T> call) {
        Predicate<Throwable> retried = RETRYABLE.and(MongoCommons::isTransientFailure).and(__ -> stillWanted.getAsBoolean() && !Thread.currentThread().isInterrupted());
        Supplier<T> attempt = () -> {
            try {
                return call.get();
            } catch (RuntimeException e) {
                if (shutdown) {
                    log.debug("The model is shutting down, so asking MongoDB {} stops with {}.", what, e.getClass().getName(), e);
                } else if (retried.test(e)) {
                    log.warn("Asking MongoDB {} failed with {}: {}. The failure is transient, so it is asked again if the retry strategy retries.", what, e.getClass().getName(), e.getMessage(), e);
                } else {
                    log.warn("Asking MongoDB {} failed with {}: {}. The failure is not retried.", what, e.getClass().getName(), e.getMessage());
                }
                throw e;
            }
        };
        return executeWithRetry(testedBeforeEachRetry(attempt, retried), retried, retryStrategy).get();
    }

    // The retry tests retried once an attempt fails, before its listeners and its backoff run, and tests nothing more
    // when the backoff is zero. A cancel that came after that would wait for MongoDB on the next attempt, so the
    // failure before it is thrown again instead, and the retry ends with it as it would have then
    private static <T extends @Nullable Object> Supplier<T> testedBeforeEachRetry(Supplier<T> attempt, Predicate<Throwable> retried) {
        AtomicReference<RuntimeException> previousFailure = new AtomicReference<>();
        return () -> {
            RuntimeException previous = previousFailure.get();
            if (previous != null && !retried.test(previous)) {
                throw previous;
            }
            try {
                return attempt.get();
            } catch (RuntimeException e) {
                previousFailure.set(e);
                throw e;
            }
        };
    }

    // Tests stopped before every attempt, the first one too, since a cancel can come after the question started and
    // before its first attempt. An attempt not made throws AttemptNotMade, which the retry rethrows without reporting
    // it as a failure
    static <T extends @Nullable Object> Supplier<T> notMadeOnceStopped(Supplier<T> attempt, BooleanSupplier stopped) {
        return () -> {
            if (stopped.getAsBoolean()) {
                throw new AttemptNotMade("The subscription was cancelled or the model shut down before MongoDB was asked where the present is");
            }
            return attempt.get();
        };
    }

    /**
     * Checks a resume position before replacing the paused run. Called without the model's monitor, since the check
     * calls the checkpoint's own {@code asString()}, and takes the monitor itself only to mark a refusal on the run that
     * is paused then.
     */
    public void checkResumePosition(String subscriptionId, StartAt startAt) {
        try {
            MongoCommons.checkStartPosition(startAt, subscriptionModelContext());
        } catch (UnsupportedStartAtException refusal) {
            if (subscriptionId != null && MongoCommons.isMissingStartPosition(refusal)) {
                synchronized (monitor) {
                    InternalSubscription paused = pausedRun(subscriptionId);
                    if (paused != null) {
                        paused.fixedResumeRefused();
                    }
                }
            }
            throw refusal;
        }
    }

    // Records the present for a subscription started at the present on a running model, so the events written from
    // then on are delivered to it whatever pause, stop or resume comes before its change stream opens. A position that
    // isn't the present is left as it is. Retried like opening a change stream, and a pause doesn't end it, so an
    // outage that ends while the subscription is paused loses nothing. A cancel or a shutdown stops it before the next
    // attempt rather than interrupting it, since the thread it runs on belongs to the executor and runs other
    // subscriptions.
    private void recordThePresent(String subscriptionId, AtomicReference<StartAt> currentStartAt, PresentAtSubscribe present, BooleanSupplier cancelled) {
        try {
            Predicate<Throwable> retried = RETRYABLE.and(__ -> !cancelled.getAsBoolean() && !Thread.currentThread().isInterrupted());
            Supplier<@Nullable Void> pin = () -> {
                pinThePresentUnlessStopped(currentStartAt, present, cancelled);
                return null;
            };
            executeWithRetry(testedBeforeEachRetry(pin, retried), retried, retryStrategy).get();
        } catch (RuntimeException e) {
            if (cancelled.getAsBoolean() || shutdown || e instanceof MongoInterruptedException || Thread.currentThread().isInterrupted()) {
                log.debug("Stopped asking MongoDB where the present is for subscription {} because it was cancelled or the model shut down.", subscriptionId, e);
            } else {
                log.warn("Gave up asking MongoDB where the present is for subscription {}, as its retry strategy says. The present isn't asked for again, and the start of the subscription is refused once a run of it opens at the present it was subscribed at.", subscriptionId, e);
            }
            throw e;
        } catch (Error e) {
            log.error("Asking MongoDB where the present is for subscription {} failed with an error, so its change stream doesn't open.", subscriptionId, e);
            throw e;
        }
    }

    // The one attempt both registration paths make, the retry on the executor thread and the subscribe's own attempt on
    // a paused or stopped model, so neither asks MongoDB once the subscription is cancelled or the model shut down.
    // A cancel that comes after the test and before the command is sent still waits for that one command
    private void pinThePresentUnlessStopped(AtomicReference<StartAt> currentStartAt, PresentAtSubscribe present, BooleanSupplier cancelled) {
        notMadeOnceStopped(() -> {
            pinThePresentUnlessNoPosition(currentStartAt, present);
            return null;
        }, () -> cancelled.getAsBoolean() || shutdown).get();
    }

    // Records the present for a dynamic position without evaluating it, so it's evaluated once, when the change stream
    // opens, and answers the recorded present if it resolves to the present then. A supplier that writes, such as
    // the one saving a durable subscription's first checkpoint, then writes once. Nothing is read for a position the
    // answer can't change, which asks MongoDB as its change stream opens
    // Caught inside the retry, so a retry strategy that maps errors never sees it, and recorded rather than thrown, so
    // the question ends answered and no run asks it again. Logged by the run that waits for the answer, if it refuses
    private void pinThePresentUnlessNoPosition(AtomicReference<StartAt> currentStartAt, PresentAtSubscribe present) {
        try {
            pinThePresent(currentStartAt, present);
        } catch (NoPositionAtThePresent e) {
            present.gaveNoPosition(e);
        }
    }

    private void pinThePresent(AtomicReference<StartAt> currentStartAt, PresentAtSubscribe present) {
        if (!present.isUsedAt(currentStartAt.get())) {
            return;
        }
        Checkpoint position = currentPosition(present.readOfThePresent);
        // Recorded on the position the subscription was made with, and kept for a position a resume put there meanwhile
        // that falls back to it, rather than asked for again. A later answer would skip what was written in between,
        // while this earlier one can only deliver an event again. A position the resume asked for itself is left as it
        // is, so MongoDB is asked for one at the present when its run opens.
        present.answered(position);
        currentStartAt.updateAndGet(present::pinnedIfSubscribedAt);
    }

    private static boolean needsThePresent(StartAt position) {
        return position.isDynamic() || MongoCommons.opensAtThePresent(position);
    }

    // Called once the subscription is registered, so refuseStart(..) on the executor thread always finds the run it
    // removes. Without the monitor, since an executor that runs a task on the thread that hands it over runs the whole
    // change stream there. A pause, a stop or a cancel can come before the hand-off, and the task then opens nothing.
    // A rejected hand-off frees the id while it holds this run, running or paused, since subscribe throws. A resume on
    // another thread that already replaced the run returned a handle of its own, so that run is left as it is
    private void startSubscription(String subscriptionId, InternalSubscription internalSubscription) {
        try {
            model.execute(() -> runUntilStopped(subscriptionId, internalSubscription));
        } catch (RuntimeException e) {
            if (!removeRunning(subscriptionId, internalSubscription)) {
                held.remove(subscriptionId, Held.paused(internalSubscription));
            }
            throw e;
        }
    }

    // Restarts with the retry strategy's backoff until the subscription is closed or the strategy gives up. A pause,
    // cancel or shutdown closes it, and a resume runs a new one, so a restart due after the backoff opens nothing for
    // a subscription that was paused or cancelled meanwhile, and its last error is logged rather than thrown. When the
    // strategy gives up, the last error is thrown on the executor thread and the subscription stays known and
    // running, so a pause and a resume start it again.
    private void runUntilStopped(String subscriptionId, InternalSubscription internalSubscription) {
        try {
            // Every run of a subscription held paused waits for the subscribe's attempt at the present, whatever its
            // position, so no run opens its change stream or calls the action for a subscribe that then throws
            if (!internalSubscription.presentAtSubscribe.subscribeSucceededFor(internalSubscription)) {
                if (Thread.currentThread().isInterrupted() && !internalSubscription.presentAtSubscribe.isCancelled()) {
                    heldPausedAfterAnInterrupt(subscriptionId, internalSubscription);
                }
                return;
            }
            // Even when the run is already closed, so a pause doesn't end the question. Outside the retry below, so a
            // question that ended without a position isn't asked again. A position that is fixed
            // and isn't the present needs no answer, such as one a resume was given, so the run doesn't wait for the
            // question or take its give-up. A dynamic one is only known once resolved, so it waits.
            try {
                if (needsThePresent(internalSubscription.currentStartAt.get()) && !awaitedThePresent(subscriptionId, internalSubscription)) {
                    return;
                }
            } catch (UnsupportedStartAtException refusal) {
                if (!MongoCommons.isStartPositionRefusal(refusal)) {
                    throw refusal;
                }
                refuseOpeningPosition(subscriptionId, internalSubscription, refusal, internalSubscription.inheritedPendingReposition());
                return;
            }
            executeWithRetry(() -> {
                if (newInternalSubscription(subscriptionId, internalSubscription, true)) {
                    newInternalSubscription(subscriptionId, internalSubscription, false);
                }
            }, RETRYABLE.and(__ -> !internalSubscription.isIntentionallyClosed()), retryStrategy).run();
        } catch (RuntimeException e) {
            if (!internalSubscription.isIntentionallyClosed()) {
                if (!(e instanceof CheckpointWriteConditionNotFulfilledException)) {
                    log.error("Gave up restarting subscription {}, as its retry strategy says. Pausing and resuming the subscription starts it again.", subscriptionId, e);
                }
                throw e;
            }
            log.debug("Stopped restarting subscription {} because it was paused, cancelled or shut down while waiting to restart after {}.", subscriptionId, e.getClass().getName(), e);
        } finally {
            internalSubscription.stoppedRestarting();
        }
    }

    // False when the run stops here, closed or refused. Only the fixed position the subscription was made with is
    // refused here, when the question ended without a position, whether MongoDB gave none or asking it failed. A
    // dynamic position goes on without the present, since it can resolve to a checkpoint, and is refused as its change
    // stream opens if it resolves to the present then. A fixed position a resume gave, or a restart from the present
    // after a loss of history, goes on and reads the present for itself as its change stream opens
    private boolean awaitedThePresent(String subscriptionId, InternalSubscription internalSubscription) {
        try {
            return internalSubscription.presentAtSubscribe.awaitedBy(internalSubscription);
        } catch (NoPositionAtThePresent e) {
            StartAt position = internalSubscription.currentStartAt.get();
            if (position.isDynamic() || !internalSubscription.presentAtSubscribe.isUsedAt(position)) {
                return true;
            }
            refuseStart(subscriptionId, internalSubscription, e.refusalOf(subscriptionId, position));
            return false;
        }
    }

    // currentStartAt tracks the last change-stream document read (updated below, even without a delivered
    // CloudEvent), shared by every attempt of runUntilStopped and by a resume, so each continues gap-free from there
    // instead of the original StartAt. From the opening until the first one it holds the position the stream opened
    // at, which for a StartAt of the present is the position currentPosition() recorded, so neither a dynamic StartAt
    // nor the present is asked again. A read that returns no document moves it to the resume token MongoDB sent with
    // that empty batch, so a subscription that matches nothing doesn't keep a position the oplog drops.
    // The try block spans opening the cursor too, since a change-stream error (history lost, failover) can surface
    // there just as well as while iterating. True when the run can reopen at the refused token's time.
    private boolean newInternalSubscription(String subscriptionId, InternalSubscription internalSubscription, boolean canReopenImmediately) {
        if (internalSubscription.isIntentionallyClosed()) {
            return false;
        }
        // Taken before anything here can throw, so only the first attempt to open the change stream counts the answer
        // as fresh
        boolean answerCameForThisOpen = internalSubscription.tookTheAnswerItWaitedFor();
        AtomicReference<StartAt> currentStartAt = internalSubscription.currentStartAt;
        Consumer<CloudEvent> action = internalSubscription.action;
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = null;
        OpenedAt openedAt = null;
        // Whether this opening has read a document or reached a position other than its resume token, after which a
        // 280 isn't about the token it opened at
        boolean readSinceOpened = false;
        // What this opening's own cursor threw, when it threw. A listener, an action or a checkpoint write can throw an
        // exception with the same code, and that one says nothing about the resume token
        RuntimeException raisedByCursor = null;
        AtomicBoolean attemptedPendingRequest = new AtomicBoolean(internalSubscription.inheritedPendingReposition());
        try {
            if (internalSubscription.recoveryPosition != null
                    && (!waitedForThePreviousRuns(subscriptionId, internalSubscription) || !internalSubscription.useRecoveryPosition())) {
                return false;
            }
            // Creating the change stream and setting its start position are part of opening it, so what they throw counts
            // as raised by the cursor too. Reading the present between them doesn't. The pipeline was built when
            // subscribing, so no filter conversion runs here.
            final ChangeStreamIterable<Document> changeStreamDocuments;
            try {
                changeStreamDocuments = configured(model.watch(internalSubscription.pipeline));
            } catch (RuntimeException e) {
                raisedByCursor = e;
                throw e;
            }
            SubscriptionModelContext subscriptionModelContext = subscriptionModelContext();
            AtomicReference<@Nullable Checkpoint> presentToOpenAt = new AtomicReference<>();
            StartAt openingPosition = MongoCommons.resolveOpeningPosition(currentStartAt,
                    tracked -> internalSubscription.resolve(tracked, subscriptionModelContext, attemptedPendingRequest), () -> {
                Checkpoint present = presentToOpenAt(internalSubscription);
                presentToOpenAt.set(present);
                return present;
            }, internalSubscription::pinOpeningPosition);
            if (internalSubscription.isIntentionallyClosed()) {
                return false;
            }
            openedAt = OpenedAt.of(openingPosition, currentStartAt.get(), internalSubscription.refusedResumeTokens);
            boolean startsOnceTheFirstReplyCame = startsOnceTheFirstReplyCame(subscriptionId, internalSubscription, openingPosition, presentToOpenAt.get(), answerCameForThisOpen);
            // Decoded outside what counts as raised by the cursor, since a custom checkpoint's asString is the caller's
            // code and a 286 from it says nothing about this change stream's history. Only the driver runs inside.
            MongoCommons.DecodedStartPosition decodedPosition = MongoCommons.decodeStartPosition(openedAt.changeStreamPosition(), subscriptionModelContext);
            try {
                ChangeStreamIterable<Document> changeStreamDocumentsAtPosition = decodedPosition.applyTo(changeStreamDocuments, ChangeStreamIterable::startAfter, ChangeStreamIterable::startAtOperationTime);
                cursor = changeStreamDocumentsAtPosition.cursor();
            } catch (RuntimeException e) {
                raisedByCursor = e;
                throw e;
            }
            if (!internalSubscription.opened(cursor, openedAt)) {
                // Closed while the change stream was opening, and the finally block closes the cursor
                return false;
            }

            if (!startsOnceTheFirstReplyCame) {
                internalSubscription.started();
            }
            // After started(), so a resume called from inside the previous run's action, or a start(true) that waits
            // for the run to start, doesn't wait for that action. A run that starts once the first reply came is
            // counted as started by the wait when it finds that action still running
            if (!waitedForThePreviousRuns(subscriptionId, internalSubscription)) {
                return false;
            }

            while (!internalSubscription.isIntentionallyClosed()) {
                // Asked before the read, so a listener decides what it may write before it knows what the read returns
                List<Consumer<Checkpoint>> quietPositionConsumers = quietPositionConsumersFor(subscriptionId);
                // Waits on the server for at most maxAwaitTime, and returns null when that batch has no document
                final ChangeStreamDocument<Document> changeStreamDocument;
                try {
                    changeStreamDocument = cursor.tryNext();
                } catch (RuntimeException e) {
                    raisedByCursor = e;
                    throw e;
                }
                if (startsOnceTheFirstReplyCame) {
                    internalSubscription.started();
                    startsOnceTheFirstReplyCame = false;
                }
                // A document already fetched when the subscription was closed is left to a resume, rather than
                // delivered to a subscription that is paused or cancelled
                if (!internalSubscription.startDelivering()) {
                    return false;
                }
                try {
                    if (changeStreamDocument == null) {
                        BsonDocument quietPosition = cursor.getResumeToken();
                        readSinceOpened |= quietPosition != null && !quietPosition.equals(openedAt.resumeToken());
                        reachedQuietPosition(internalSubscription, quietPosition, quietPositionConsumers);
                        continue;
                    }
                    readSinceOpened = true;
                    MongoCloudEventsToJsonDeserializer.deserializeToCloudEvent(changeStreamDocument, timeRepresentation)
                            .map(cloudEvent -> new CheckpointAwareCloudEvent(cloudEvent, new MongoResumeTokenCheckpoint(changeStreamDocument.getResumeToken())))
                            .ifPresent(executeWithRetry(attemptWhileOpen(internalSubscription, action), RETRYABLE.and(__ -> !internalSubscription.isIntentionallyClosed()), retryStrategy));
                    internalSubscription.recordReadPosition(StartAt.checkpoint(new MongoResumeTokenCheckpoint(changeStreamDocument.getResumeToken())));
                } finally {
                    internalSubscription.stoppedDelivering();
                }
            }
        } catch (RuntimeException e) {
            // Judged from this opening alone, never from the shared position, which a resume can have set meanwhile, and
            // only for what its own cursor threw
            BsonDocument refusedResumeToken = e == raisedByCursor ? MongoCommons.refusedResumeToken(e, openedAt, readSinceOpened) : null;
            BsonTimestamp refusedTokenTime = refusedResumeToken == null ? null : MongoCommons.clusterTimeOf(refusedResumeToken);
            // Also for a run a pause closed or a resume replaced, since it records a fact about the token and moves no
            // position. A later opening can use the token's time while the record retains it.
            if (refusedTokenTime != null && internalSubscription.refusedResumeTokens.add(requireNonNull(refusedResumeToken), refusedTokenTime) && !shutdown) {
                log.warn(MongoCommons.resumeTokenRefusedFallbackMessage(subscriptionId, refusedResumeToken, refusedTokenTime), e);
            }
            if (internalSubscription.isIntentionallyClosed()) {
                log.debug("Caught {} (message={}) for subscription {}, this might happen when a subscription is paused or cancelled.", e.getClass().getName(), e.getMessage(), subscriptionId, e);
            } else if (e instanceof CheckpointWriteConditionNotFulfilledException) {
                // Stays known and pausable, unlike the history-lost branch below, since forgetting it here would let
                // the strategy pause a subscription the model no longer knows about. Logged at error level because
                // the exception leaves the model right after this and the outer retry won't restart on it, so
                // nothing else would say why the node went quiet.
                log.error("Checkpoint write for subscription {} was refused: {}. A node with a newer lease has already written this subscription's checkpoint or its write version, so delivery stops here rather than retrying. The subscription stays known and running until the next lease refresh pauses it. The refused write was for an event, for a position reached while no event matched, or for this node's write version stored with the checkpoint the start position was read from.", subscriptionId, e.getMessage(), e);
                throw e;
            } else if (e instanceof NoPositionAtThePresent noPosition && internalSubscription.presentAtSubscribe.gave(noPosition)) {
                refuseStart(subscriptionId, internalSubscription, noPosition.refusalOf(subscriptionId, currentStartAt.get()));
            } else if (e instanceof NoPositionAtThePresent noPosition) {
                // Read by this run for a position a resume gave, or for a restart after a loss of history. Held paused,
                // since a retry asks the same server and a run left neither running nor paused can't be resumed
                heldPausedWithoutAPosition(subscriptionId, internalSubscription, noPosition);
            } else if (cursor == null && e instanceof UnsupportedStartAtException unsupportedStartAt
                    && MongoCommons.isStartPositionRefusal(unsupportedStartAt)) {
                // Only a catch-up's position or a checkpoint that holds no position before the cursor exists, since an
                // action can throw this type too, as can the function with another position, and those restart like
                // any other failure.
                refuseOpeningPosition(subscriptionId, internalSubscription, unsupportedStartAt, attemptedPendingRequest.get());
            } else if (e == raisedByCursor && isChangeStreamHistoryLost(e)) {
                // Only what this opening's own cursor threw, since a 286 from a listener, an action or a checkpoint
                // write says nothing about this change stream's history, and restarting at the present for it would
                // skip events the oplog still holds. That one restarts below from the unchanged position.
                // A loss reported as the change stream opens comes before the wait above, and a listener that takes
                // the subscription over can call the action, as a catch-up replay does
                if (!waitedForThePreviousRuns(subscriptionId, internalSubscription)) {
                    return false;
                }
                if (takenOverAfterHistoryLoss(subscriptionId, internalSubscription, openedAt, e)) {
                    return false;
                }
                if (restartSubscriptionsOnChangeStreamHistoryLost) {
                    StartAt restartPosition = restartPositionAfterHistoryLost(subscriptionId, internalSubscription, e);
                    if (restartPosition != null) {
                        internalSubscription.movedUnlessReplacedTo(restartPosition);
                    }
                    throw e;
                } else {
                    refuseStart(subscriptionId, internalSubscription, historyLostRefusalOf(subscriptionId, internalSubscription.currentStartAt.get(), openedAt, e));
                }
            } else if (shutdown) {
                log.debug("Subscription {} is shutting down, ignoring {}.", subscriptionId, e.getClass().getName(), e);
            } else if (refusedTokenTime != null) {
                // At this point any fixed checkpoint still holds the refused token. A dynamic start must wait
                // until the retry callback has had a chance to change the checkpoint the supplier reads.
                if (canReopenImmediately && currentStartAt.get() instanceof StartAtCheckpoint) {
                    return true;
                }
                throw e;
            } else if (refusedResumeToken != null) {
                // The same token is refused on every attempt
                UnsupportedStartAtException refusal = new UnsupportedStartAtException(StartAt.checkpoint(new MongoResumeTokenCheckpoint(refusedResumeToken)),
                        MongoCommons.unreadableResumeTokenRefusedMessage(subscriptionId, refusedResumeToken));
                refusal.initCause(e);
                refuseStart(subscriptionId, internalSubscription, refusal);
            } else {
                log.warn("Error caught for subscription {}: {} {}. Will restart!", subscriptionId, e.getClass().getName(), e.getMessage(), e);
                throw e;
            }
        } finally {
            if (cursor != null) {
                internalSubscription.stopped();
                try {
                    cursor.close();
                } catch (Exception closeException) {
                    log.debug("Failed to close cursor for subscription {}, this can happen if the connection was already closed.", subscriptionId, closeException);
                }
            }
        }
        return false;
    }

    // What a handle of the subscription throws, whichever run it was returned for. A refusal of any run reaches every
    // handle, and a hold reaches the handles returned for the held run and the runs before it, so a resume handle
    // whose run hasn't opened yet doesn't throw the hold that run ends. A run that starts after a hold clears it for
    // all of them. A refused reposition fails only its own handle. A handle that finds a failure waits for the map
    // update to end, so the ID is already free after a refused start or paused again after a refused reposition.
    private Supplier<@Nullable RuntimeException> failureOf(String subscriptionId, InternalSubscription returnedFor) {
        FirstStart firstStart = returnedFor.firstStart;
        int number = returnedFor.number;
        return () -> {
            RuntimeException failure = switch (returnedFor.resumeFailure) {
                case null -> firstStart.failure(number);
                case UnsupportedStartAtException refusal -> copyOf(refusal);
                case RuntimeException refusal -> refusal;
            };
            if (failure != null) {
                held.computeIfPresent(subscriptionId, (__, current) -> current);
            }
            return failure;
        };
    }

    private void refuseOpeningPosition(String subscriptionId, InternalSubscription attempted, UnsupportedStartAtException refusal, boolean attemptedPendingRequest) {
        if (!MongoCommons.isMissingStartPosition(refusal) || !attempted.isRepositioning()
                || !restorePausedResume(subscriptionId, attempted, refusal, attemptedPendingRequest)) {
            refuseStart(subscriptionId, attempted, refusal);
        }
    }

    // The failed attempt answers only its own handle. The paused run and its waiters still belong to the subscription.
    private boolean restorePausedResume(String subscriptionId, InternalSubscription attempted, RuntimeException refusal, boolean attemptedPendingRequest) {
        ResumeReplacement replacement = attempted.resumeReplacement;
        if (replacement == null) {
            return false;
        }
        held.computeIfPresent(subscriptionId, (__, current) -> {
            if (current.paused() || current.run() != attempted) {
                return current;
            }
            InternalSubscription paused = replacement.paused();
            paused.restoreAfterRefusedResume(replacement, attemptedPendingRequest);
            attempted.resumeReplacement = null;
            attempted.resumeFailure = refusal;
            attempted.firstStart.forgetResume(attempted.number);
            return Held.paused(paused);
        });
        if (attempted.resumeFailure != null) {
            attempted.startedLatch.countDown();
            log.error("Cannot resume subscription {}. The subscription is still paused.", subscriptionId, refusal);
        }
        return true;
    }

    // Refused rather than retried, since a retry runs without end by default and the start never ends. Whoever takes
    // the run out of the map first decides. A pause or a cancel that got there first owns what happens next, and a
    // resume asks the start again. Recorded inside the map's atomic update, so whoever reads the run as gone finds the
    // failure, and without the model's monitor, since whoever holds it may be waiting for this handle. A handle that
    // finds the failure waits for that update to end before it throws, as failureOf(..) says, so the id is free by
    // then also for a run that had started, whose waiters were released already. The start refusal listeners are told
    // last, and only when this run was still in the map. Logged at debug level before the update, and at error level
    // only once it refused this run. A cancel or a shutdown marks the question for the present inside the update for
    // the id, so a run refused for a give-up that mark caused finds the run gone or the mark set, and the cancel owns
    // the run
    private void refuseStart(String subscriptionId, InternalSubscription internalSubscription, UnsupportedStartAtException refusal) {
        log.debug("Cannot open the change stream of subscription {} at its start position.", subscriptionId, refusal);
        AtomicBoolean refused = new AtomicBoolean();
        held.computeIfPresent(subscriptionId, (__, current) -> {
            if (current.paused() || current.run() != internalSubscription || internalSubscription.presentAtSubscribe.isCancelled()) {
                return current;
            }
            internalSubscription.recordFailureToStart(refusal);
            refused.set(true);
            return null;
        });
        internalSubscription.releaseWaitersOfAFailedStart();
        if (refused.get()) {
            log.error("Cannot open the change stream of subscription {} at its start position, will not restart subscription!", subscriptionId, refusal);
            startRefused(subscriptionId, refusal);
        } else {
            log.debug("Subscription {} was paused, resumed or cancelled while its change stream failed to open, so it isn't refused.", subscriptionId);
        }
    }

    // For a run whose thread was interrupted while it waited for the subscribe's attempt at the present. Paused rather
    // than left running with no change stream, and its handles throw, so a start(true) and a waitUntilStarted(..) don't
    // count it as started. A resume opens it again. The start refusal listeners are told it is held, as for a run held
    // without a position, so a wrapper holding a lease for it gives the lease up
    private void heldPausedAfterAnInterrupt(String subscriptionId, InternalSubscription internalSubscription) {
        UnsupportedStartAtException failure = new UnsupportedStartAtException(internalSubscription.currentStartAt.get(), "The thread opening the change stream of subscription \""
                + subscriptionId + "\" was interrupted while it waited for the subscribe's attempt at the present. It is paused, and resuming it opens the change stream again.");
        if (pausedOnThisRun(subscriptionId, internalSubscription, failure)) {
            internalSubscription.releaseWaitersOfAFailedStart();
            log.error("Subscription {} was interrupted before its change stream opened. It is paused, and resuming it opens the change stream again.", subscriptionId, failure);
            heldPaused(subscriptionId, failure);
        } else {
            log.debug("Subscription {} was interrupted before its change stream opened, but it was paused, resumed, cancelled or shut down meanwhile.", subscriptionId);
        }
    }

    // The start refusal listeners are told it is held, not refused, since a refusal tells them the id is free and this
    // run keeps it. The history loss listeners were asked about a loss before the restart, and there is no position to
    // tell them it restarts from. The handle a resume returned for this run throws the refusal from its next wait on,
    // also when an earlier wait counted this run as started, and so does the handle subscribe returned, until a later
    // run starts. The refusal is recorded under the model's monitor before the run is changed to paused, so a
    // start(true) that finds the run no longer running reads the refusal, and it releases its waiters once the run is
    // paused, so a waiter the refusal releases finds the run paused
    private void heldPausedWithoutAPosition(String subscriptionId, InternalSubscription internalSubscription, NoPositionAtThePresent noPosition) {
        UnsupportedStartAtException refusal = noPosition.heldRefusalOf(subscriptionId, internalSubscription.currentStartAt.get());
        if (pausedOnThisRun(subscriptionId, internalSubscription, refusal)) {
            internalSubscription.releaseWaitersOfAFailedStart();
            log.error("Cannot open the change stream of subscription {} at the present: {} It is paused, and resuming it asks MongoDB again.", subscriptionId, noPosition.getMessage(), noPosition);
            heldPaused(subscriptionId, refusal);
        } else {
            log.debug("Cannot open the change stream of subscription {} at the present, but it was paused, resumed or cancelled meanwhile, so it isn't held.", subscriptionId, noPosition);
        }
    }

    private ChangeStreamIterable<Document> configured(ChangeStreamIterable<Document> changeStream) {
        ChangeStreamIterable<Document> configured = changeStream;
        if (batchSize != null) {
            configured = configured.batchSize(batchSize);
        }
        if (maxAwaitTime != null) {
            configured = configured.maxAwaitTime(maxAwaitTime.toMillis(), MILLISECONDS);
        }
        return configured;
    }

    // Checked before every attempt, a retry included, so no attempt starts once this has read the run closed. Nothing
    // locks the check and the call together, so an attempt can still start just after a cancel returns, and one that
    // has already started can still be running when a pause or a cancel returns. The retry ends without telling the
    // strategy's listeners, since skipping the attempt is no error
    private static Consumer<CloudEvent> attemptWhileOpen(InternalSubscription internalSubscription, Consumer<CloudEvent> action) {
        return cloudEvent -> {
            if (internalSubscription.isIntentionallyClosed()) {
                throw new AttemptNotMade("The subscription was paused or cancelled before the action was called");
            }
            action.accept(cloudEvent);
        };
    }

    private List<Consumer<Checkpoint>> quietPositionConsumersFor(String subscriptionId) {
        if (quietPositionListeners.isEmpty()) {
            return List.of();
        }
        List<Consumer<Checkpoint>> consumers = new ArrayList<>(quietPositionListeners.size());
        for (QuietPositionListener listener : quietPositionListeners) {
            Consumer<Checkpoint> consumer = listener.beforeReading(subscriptionId);
            if (consumer != null) {
                consumers.add(consumer);
            }
        }
        return consumers;
    }

    // The token of an empty batch is a position every matching document before it was returned from, and the action
    // has completed for each of them, since this thread runs the action before it reads again. A run that was closed
    // moves nothing, so it cannot undo the position a resume was given. Without a token there is nothing to move to
    private void reachedQuietPosition(InternalSubscription internalSubscription, @Nullable BsonDocument resumeToken, List<Consumer<Checkpoint>> quietPositionConsumers) {
        if (resumeToken == null) {
            return;
        }
        Checkpoint quietPosition = new MongoResumeTokenCheckpoint(resumeToken);
        if (internalSubscription.movedWhileOpenTo(StartAt.checkpoint(quietPosition))) {
            quietPositionConsumers.forEach(consumer -> consumer.accept(quietPosition));
        }
    }

    // False when the run stops instead, closed while it waited
    private boolean waitedForThePreviousRuns(String subscriptionId, InternalSubscription internalSubscription) {
        if (internalSubscription.waitForThePreviousRuns(subscriptionId)) {
            return true;
        }
        log.debug("Subscription {} was paused or cancelled while it waited for the action of a run it replaced, so this run stops.", subscriptionId);
        return false;
    }

    // Asks the listeners in the order they were added, and the first that takes the subscription over gets it. A
    // listener that throws fails this attempt, so the retry asks again. True when a listener took the subscription
    // over, whether or not the run was still current to pause
    private boolean takenOverAfterHistoryLoss(String subscriptionId, InternalSubscription internalSubscription, @Nullable OpenedAt openedAt, RuntimeException historyLost) {
        Checkpoint lostFrom = MongoCommons.lostFrom(internalSubscription.currentStartAt.get(), openedAt);
        if (lostFrom == null || historyLossListeners.isEmpty()) {
            return false;
        }
        // Before the listeners, which can record the loss on the subscription now holding the id
        if (!isRunningOn(subscriptionId, internalSubscription)) {
            log.debug("There was not enough oplog to resume subscription {} from {}, but it was paused, resumed or cancelled meanwhile, so no listener is asked.",
                    subscriptionId, lostFrom.asString(), historyLost);
            return true;
        }
        HistoryLossHandling.TakeOver takeOver = null;
        try {
            for (HistoryLossListener listener : historyLossListeners) {
                if (listener.handleHistoryLoss(subscriptionId, lostFrom) instanceof HistoryLossHandling.TakeOver taken) {
                    takeOver = taken;
                    break;
                }
            }
        } catch (RuntimeException e) {
            e.addSuppressed(historyLost);
            log.warn("There was not enough oplog to resume subscription {} from {}, and a listener failed when asked what to do about it, so it is not restarted yet. Its retry strategy decides whether to ask again.",
                    subscriptionId, lostFrom.asString(), e);
            throw e;
        }
        if (takeOver == null) {
            return false;
        }
        if (!pausedOnThisRun(subscriptionId, internalSubscription)) {
            log.debug("There was not enough oplog to resume subscription {} from {}, and a listener took it over, but it was paused, resumed or cancelled meanwhile, so the takeover is dropped.",
                    subscriptionId, lostFrom.asString(), historyLost);
            return true;
        }
        log.warn("There was not enough oplog to resume subscription {} from {}, so it is paused, and a listener took it over.", subscriptionId, lostFrom.asString(), historyLost);
        try {
            takeOver.afterPause().run();
        } catch (RuntimeException e) {
            log.error("The listener that took subscription {} over after its history was lost failed once it was paused, so it stays paused. Resuming it starts it again.", subscriptionId, e);
        }
        return true;
    }

    // Whether the subscription is still running on this run, which a pause, a resume, a cancel and a shutdown end
    private boolean isRunningOn(String subscriptionId, InternalSubscription internalSubscription) {
        synchronized (monitor) {
            return !shutdown && runningRun(subscriptionId) == internalSubscription;
        }
    }

    // Under the model's monitor, which every pause, resume and cancel holds. Only while it is still on this run, as for
    // refuseStart(..). Changes it to paused before it closes the cursor, as a pause does, waits for no action while the
    // monitor is held, and closes the cursor once it has let go of it
    private boolean pausedOnThisRun(String subscriptionId, InternalSubscription internalSubscription) {
        return pausedOnThisRun(subscriptionId, internalSubscription, null);
    }

    // A run held for a refusal records it before the run leaves the running subscriptions, so a start(true) that finds
    // the run gone reads it, and releases its waiters only once the map holds the run paused, so a waiter it releases
    // finds the run paused. Both under the monitor, which a cancel takes too, so no cancel comes between them
    private boolean pausedOnThisRun(String subscriptionId, InternalSubscription internalSubscription, @Nullable UnsupportedStartAtException heldFor) {
        Runnable close;
        synchronized (monitor) {
            if (shutdown || runningRun(subscriptionId) != internalSubscription) {
                return false;
            }
            if (heldFor != null) {
                internalSubscription.recordHeld(heldFor);
            }
            // The executor thread only removes a running run, so under the monitor this is still the run's entry
            pauseRunning(subscriptionId, internalSubscription);
            internalSubscription.markClosed();
            if (heldFor != null) {
                internalSubscription.releaseHeld();
            }
            close = pendingClose(internalSubscription::closeCursors);
        }
        close.run();
        return true;
    }

    // Decides where the subscription restarts and logs one warning that says so. The listeners are told the present
    // before the restart from it, and a listener that throws fails this attempt so the retry runs it again. Without an
    // operation time in the reply to ping, the restart is refused while a listener stores this subscription's restart
    // position, since that listener would keep the lost one stored. Otherwise it restarts from now. A listener asks
    // the run whether a resume or a cancel came while this asked for the present
    private @Nullable StartAt restartPositionAfterHistoryLost(String subscriptionId, InternalSubscription internalSubscription, RuntimeException historyLost) {
        Document reply;
        try {
            reply = model.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND);
        } catch (RuntimeException e) {
            e.addSuppressed(historyLost);
            log.warn("There was not enough oplog to resume subscription {}, and asking MongoDB for the current time failed, so it is not restarted yet. Its retry strategy decides whether to try the restart again.", subscriptionId, e);
            throw e;
        }
        BsonTimestamp operationTime = MongoCommons.operationTimeAfter(reply);
        if (operationTime == null) {
            if (!restartPositionStoredBySomeListener(subscriptionId)) {
                log.warn("There was not enough oplog to resume subscription {}, will restart subscription from current time. The events from the lost position up to the restart are skipped. The reply to {} had no {}, so the restart asks for it again when it opens the change stream. Reply was: {}",
                        subscriptionId, MongoCommons.CURRENT_OPERATION_TIME_COMMAND.toJson(), MongoCommons.OPERATION_TIME, reply.toJson(), historyLost);
                return StartAt.now();
            }
            log.warn("There was not enough oplog to resume subscription {}. The reply to {} had no {}, and a listener stores the restart position of this subscription, so it is not restarted. Its retry strategy decides whether to try the restart again. Reply was: {}",
                    subscriptionId, MongoCommons.CURRENT_OPERATION_TIME_COMMAND.toJson(), MongoCommons.OPERATION_TIME, reply.toJson(), historyLost);
            return null;
        }
        Checkpoint present = new MongoOperationTimeCheckpoint(operationTime);
        try {
            historyLossListeners.forEach(listener -> listener.restartingAfterHistoryLoss(subscriptionId, present, internalSubscription::isCurrent));
        } catch (RuntimeException e) {
            log.warn("There was not enough oplog to resume subscription {}, and a listener failed on operation time {}, where it would restart, so it is not restarted yet. Its retry strategy decides whether to try the restart again.", subscriptionId, operationTime, e);
            throw e;
        }
        log.warn("There was not enough oplog to resume subscription {}, will restart subscription from current time, operation time {}. The events from the lost position up to the restart are skipped.", subscriptionId, operationTime, historyLost);
        return StartAt.checkpoint(present);
    }

    // A listener that throws fails this attempt, as it does when told the present
    private boolean restartPositionStoredBySomeListener(String subscriptionId) {
        try {
            return historyLossListeners.stream().anyMatch(listener -> listener.storesRestartPositionOf(subscriptionId));
        } catch (RuntimeException e) {
            log.warn("There was not enough oplog to resume subscription {}, and a listener failed when asked whether it stores where the subscription restarts, so it is not restarted yet. Its retry strategy decides whether to try the restart again.", subscriptionId, e);
            throw e;
        }
    }

    public void addHistoryLossListener(HistoryLossListener listener) {
        requireNonNull(listener, HistoryLossListener.class.getSimpleName() + " cannot be null");
        historyLossListeners.add(listener);
    }

    public void removeHistoryLossListener(HistoryLossListener listener) {
        requireNonNull(listener, HistoryLossListener.class.getSimpleName() + " cannot be null");
        historyLossListeners.remove(listener);
    }

    public void addStartRefusalListener(StartRefusalListener listener) {
        StartRefusalListeners.add(startRefusalListeners, listener);
    }

    public void removeStartRefusalListener(StartRefusalListener listener) {
        StartRefusalListeners.remove(startRefusalListeners, listener);
    }

    // While the run held for refusal is still the subscription's paused run. A resume, a start(true) and a cancel take
    // that run out of the paused ones, and a shutdown removes it, so a pause or a stop after a resume, and a later
    // subscribe with the same id, hold another run paused
    public boolean isHeldPausedFor(String subscriptionId, UnsupportedStartAtException refusal) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(refusal, UnsupportedStartAtException.class.getSimpleName() + " cannot be null");
        InternalSubscription paused = pausedRun(subscriptionId);
        return !shutdown && paused != null && paused.isHeldFor(refusal);
    }

    // Each listener gets a copy, so what one adds to it doesn't show up in what a handle throws or another listener gets
    private void startRefused(String subscriptionId, UnsupportedStartAtException refusal) {
        StartRefusalListeners.tellEach(startRefusalListeners, listener -> listener.handleStartRefusal(subscriptionId, copyOf(refusal)),
                e -> log.error("A listener failed when told that the start position of subscription {} was refused. The subscription stays refused, and the other listeners are told.", subscriptionId, e));
    }

    // Each listener gets a copy, as in startRefused, with the refusal the run holds as its cause, which
    // isHeldPausedFor(..) knows it by
    private void heldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
        StartRefusalListeners.tellEach(startRefusalListeners, listener -> listener.handleHeldPaused(subscriptionId, copyOf(refusal)),
                e -> log.error("A listener failed when told that subscription {} is held paused. The subscription stays paused, and the other listeners are told.", subscriptionId, e));
    }

    public void addQuietPositionListener(QuietPositionListener listener) {
        requireNonNull(listener, QuietPositionListener.class.getSimpleName() + " cannot be null");
        quietPositionListeners.add(listener);
    }

    public void removeQuietPositionListener(QuietPositionListener listener) {
        requireNonNull(listener, QuietPositionListener.class.getSimpleName() + " cannot be null");
        quietPositionListeners.remove(listener);
    }

    // A mongos reports a position whose history is gone with the first reply of the change stream rather than as it
    // opens, so a run that opens at a position of the past through one counts as started only once that reply came.
    // Only a present read for this open is never gone. That is the present this open read, and the answer to the
    // subscribe's question for the present when it came while this run waited for it and this is the run's first open.
    // An answer a run found already there, as after subscribing on a stopped model or after a pause before the first
    // reply, can be gone by now. Asked of MongoDB once per model, and again after a failed ask. A failed ask waits for
    // the first reply rather than failing the open, since that is right on a mongos and on a replica set alike and
    // costs only the wait
    private boolean startsOnceTheFirstReplyCame(String subscriptionId, InternalSubscription run, StartAt openingPosition, @Nullable Checkpoint presentToOpenAt, boolean answerCameForThisOpen) {
        if (!(openingPosition instanceof StartAt.StartAtCheckpoint atCheckpoint) || atCheckpoint.checkpoint == presentToOpenAt
                || (answerCameForThisOpen && run.presentAtSubscribe.isTheAnswer(atCheckpoint.checkpoint))) {
            return false;
        }
        Boolean mongos = throughAMongos;
        if (mongos == null) {
            try {
                mongos = MongoCommons.isMongos(model::runCommand);
            } catch (RuntimeException e) {
                log.warn("Cannot ask MongoDB whether subscription {} reaches it through a mongos, so it counts as started once its change stream's first reply came.", subscriptionId, e);
                return true;
            }
            throughAMongos = mongos;
        }
        return mongos;
    }

    // For a loss of history while restarts after one are off. The position is the one whose history is gone, and the
    // current one when there is no checkpoint to name, such as for a start at the present
    private static UnsupportedStartAtException historyLostRefusalOf(String subscriptionId, StartAt currentStartAt, @Nullable OpenedAt openedAt, RuntimeException historyLost) {
        Checkpoint lostFrom = MongoCommons.lostFrom(currentStartAt, openedAt);
        UnsupportedStartAtException refusal = new StartPositionLostException(lostFrom == null ? currentStartAt : StartAt.checkpoint(lostFrom), lostFrom,
                "There was not enough oplog to resume subscription \"" + subscriptionId + "\"" + (lostFrom == null ? "" : " from " + lostFrom.asString())
                        + ", and restartSubscriptionsOnChangeStreamHistoryLost is off, so it is not restarted. To get the events it missed, replay or "
                        + "rebuild it from the event store with a catch-up subscription. Removing its checkpoint from the durable storage, or turning "
                        + "restartSubscriptionsOnChangeStreamHistoryLost on, resumes it from the present and skips the events written between the lost "
                        + "position and now. "
                        + SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT);
        refusal.initCause(historyLost);
        return refusal;
    }

    // The position the run's change stream opens at when its position resolves to the present. Refused for a dynamic
    // position the subscription was made with whose question ended without a position, as a start at the present is,
    // since a later present skips what was written since the subscribe
    private Checkpoint presentToOpenAt(InternalSubscription run) {
        NoPositionAtThePresent noPosition = run.presentAtSubscribe.noPositionAt(run.currentStartAt.get());
        if (noPosition != null) {
            throw noPosition;
        }
        return currentPosition(run.readOfThePresent);
    }

    // The position a change stream at the present opens at, from the operation time of a ping reply, or from one read of
    // the change stream when the reply has none
    private Checkpoint currentPosition(ReadOfThePresent read) {
        Document reply = model.runCommand(MongoCommons.CURRENT_OPERATION_TIME_COMMAND);
        BsonTimestamp operationTime = MongoCommons.operationTimeAfter(reply);
        if (operationTime != null) {
            return new MongoOperationTimeCheckpoint(operationTime);
        }
        log.warn(MongoCommons.noOperationTimeToPinToMessage(reply));
        return positionReadFromTheChangeStream(read);
    }

    // Opening at an event's commit time delivers that event and the rest of its transaction. An empty read gives the
    // resume token MongoDB sent with that batch. The cursor is known to whoever owns the read while it is open, so a
    // close of the owner ends a read that waits in tryNext() for up to maxAwaitTime
    private Checkpoint positionReadFromTheChangeStream(ReadOfThePresent read) {
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = configured(model.watch(List.of())).cursor();
        try {
            if (!read.opened(cursor)) {
                throw new IllegalStateException("The read of the present was closed as it opened.");
            }
            ChangeStreamDocument<Document> changeStreamDocument = cursor.tryNext();
            if (changeStreamDocument == null) {
                BsonDocument resumeToken = cursor.getResumeToken();
                if (resumeToken == null) {
                    throw new NoPositionAtThePresent("A read of the change stream returned no event and no resume token.");
                }
                return new MongoResumeTokenCheckpoint(resumeToken);
            }
            BsonTimestamp clusterTime = changeStreamDocument.getClusterTime();
            if (clusterTime == null) {
                throw new NoPositionAtThePresent("A read of the change stream returned an event with no cluster time.");
            }
            return new MongoOperationTimeCheckpoint(clusterTime);
        } finally {
            read.ended(cursor);
            try {
                cursor.close();
            } catch (Exception closeException) {
                log.debug("Failed to close the change stream read to record the present, this can happen if the connection was already closed.", closeException);
            }
        }
    }

    // The causes too, since Spring Data wraps the driver's exception in one of its own
    private static boolean isChangeStreamHistoryLost(Throwable throwable) {
        for (Throwable t = throwable; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof MongoCommandException mongoCommandException && mongoCommandException.getErrorCode() == MongoCommons.CHANGE_STREAM_HISTORY_LOST_ERROR_CODE) {
                return true;
            }
        }
        return false;
    }

    /**
     * Cancels a subscription, and returns the close of its cursors. The model runs the close once it has let go of its
     * monitor, so a close that waits for the server doesn't keep a call for another subscription waiting.
     */
    public Runnable cancelSubscription(String subscriptionId) {
        claimed.remove(subscriptionId);
        // The cancel is marked on the question for the present in the same map update that removes the registration, so
        // a run that finds the mark and gives up on the present finds no run to refuse once refuseStart(..) gets the
        // update for the id. A subscribe whose attempt tests the mark asks MongoDB nothing. The cursor closes after the
        // update
        AtomicReference<@Nullable Held> removed = new AtomicReference<>();
        held.computeIfPresent(subscriptionId, (__, current) -> {
            current.run().presentAtSubscribe.cancelStarted();
            removed.set(current);
            return null;
        });
        Held cancelled = removed.get();
        if (cancelled == null) {
            return () -> {
            };
        }
        return pendingClose(cancelled.run().cancel(subscriptionId));
    }

    /**
     * Takes the model's monitor itself while it cancels every subscription, and closes their cursors and shuts the
     * executor down without it.
     * A cancel that throws doesn't stop the others or the executor's shutdown, and the first failure is thrown once
     * they are all done, with the rest added as suppressed.
     * A shutdown that starts while an earlier one still closes cursors or shuts the executor down returns only once
     * that one has, and throws only its own failures, not the earlier one's.
     * Before the executor shuts down it waits, without the monitor, for each cursor close that a cancel, a pause or a
     * stop started earlier and still runs, so no such close is still running once it returns. The failures of those
     * closes are thrown to the calls that started them.
     * <p>
     * A shutdown called from inside such a close can't wait for that close. If another shutdown has already begun, it
     * returns at once, and the first one closes the remaining cursors and shuts the executor down.
     */
    public void shutdown() {
        List<RuntimeException> failures = new ArrayList<>();
        List<Runnable> closes = new ArrayList<>();
        boolean first;
        synchronized (monitor) {
            first = !shutdown;
            running = false;
            // Every waiter is released before the first close, since a close waits for the server, and one that stalls
            // or throws would keep the waiters of the subscriptions after it. Before the flag too, since a Spring
            // handle that sees the flag stops waiting and answers false unless the cancel is already recorded. Inside the
            // update for the id, so refuseStart(..) either refused the run before or finds the cancel published
            for (String subscriptionId : held.keySet()) {
                held.computeIfPresent(subscriptionId, (__, current) -> {
                    current.run().publishCancel(subscriptionId);
                    return current;
                });
            }
            shutdown = true;
            claimed.clear();
            // Every run is cancelled here, running and paused, so a question for the present still waiting for an
            // executor thread isn't asked while the executor shuts down below. Through this class's own cancel, not the
            // model's, so an override of cancelSubscription runs no code under the monitor and a second shutdown finds
            // nothing left to cancel
            for (String subscriptionId : List.copyOf(held.keySet())) {
                try {
                    closes.add(cancelSubscription(subscriptionId));
                } catch (RuntimeException e) {
                    failures.add(e);
                }
            }
        }
        if (!first) {
            // Inside a cursor close, don't wait at all. The first shutdown may be waiting for this close, and two
            // closes that both call shutdown() would wait for each other
            if (isRunningAPendingClose()) {
                return;
            }
            awaitTheFirstShutdown();
        }
        try {
            // Before the executor shuts down, so a run reading from a cursor ends rather than holding its thread
            for (Runnable close : closes) {
                try {
                    close.run();
                } catch (RuntimeException e) {
                    failures.add(e);
                }
            }
            awaitPendingCloses();
            try {
                model.shutdownExecutor();
            } catch (RuntimeException e) {
                failures.add(e);
            }
        } finally {
            if (first) {
                firstShutdownDone.countDown();
            }
        }
        throwTheFirstOf(failures);
    }

    // An interrupt doesn't end the wait, as it didn't end the wait for the monitor the first shutdown held while it
    // closed, and is set again on the thread afterwards
    private void awaitTheFirstShutdown() {
        awaitUninterruptibly(firstShutdownDone);
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    // Registers a cursor close to run after the caller lets go of the monitor. The caller holds the monitor in the
    // section that marks the run closed, so a shutdown that takes it later finds the close
    private Runnable pendingClose(Runnable close) {
        PendingClose pending = new PendingClose(close);
        pendingCloses.add(pending);
        return pending;
    }

    // Runs each close still registered, or waits for the thread already running it, until only closes this thread is
    // itself running are left. Those can't finish before this returns. An interrupt doesn't end the wait, as it didn't
    // end the wait for the monitor a cancel held while it closed. A failure belongs to the caller that registered the
    // close, so it isn't thrown here
    private void awaitPendingCloses() {
        List<PendingClose> others;
        while (!(others = pendingCloses.stream().filter(pending -> !pending.isRunningOnThisThread()).toList()).isEmpty()) {
            others.forEach(PendingClose::closeOrAwait);
        }
    }

    // True inside a cursor close, for example in a MongoDB command listener
    private boolean isRunningAPendingClose() {
        return pendingCloses.stream().anyMatch(PendingClose::isRunningOnThisThread);
    }

    // Runs once, on whichever thread claims it first. The caller it was returned to waits for it either way and throws
    // what the close threw
    private final class PendingClose implements Runnable {
        private final Runnable close;
        private final AtomicBoolean claimed = new AtomicBoolean();
        private final CountDownLatch done = new CountDownLatch(1);
        private volatile @Nullable RuntimeException failure;
        private volatile @Nullable Thread runningThread;

        private PendingClose(Runnable close) {
            this.close = close;
        }

        @Override
        public void run() {
            closeOrAwait();
            RuntimeException thrown = failure;
            if (thrown != null) {
                throw thrown;
            }
        }

        private void closeOrAwait() {
            if (!claimed.compareAndSet(false, true)) {
                awaitUninterruptibly(done);
                return;
            }
            try {
                runningThread = Thread.currentThread();
                close.run();
            } catch (RuntimeException e) {
                failure = e;
            } finally {
                runningThread = null;
                pendingCloses.remove(this);
                done.countDown();
            }
        }

        private boolean isRunningOnThisThread() {
            return runningThread == Thread.currentThread();
        }
    }

    private static void throwTheFirstOf(List<RuntimeException> failures) {
        if (!failures.isEmpty()) {
            RuntimeException first = failures.getFirst();
            // The same exception instance can reach the list twice, and adding an exception to itself as suppressed throws IllegalArgumentException
            failures.subList(1, failures.size()).stream().filter(failure -> failure != first).forEach(first::addSuppressed);
            throw first;
        }
    }

    /**
     * Takes the model's monitor itself while it pauses every subscription, and waits for their running actions without
     * it.
     */
    public void stop() {
        List<RuntimeException> failures = new ArrayList<>();
        Map<String, InternalSubscription> paused = new LinkedHashMap<>();
        List<Runnable> closes = new ArrayList<>();
        synchronized (monitor) {
            if (shutdown) {
                return;
            }
            running = false;
            // A copy of the ids, since a pause changes each one from running to paused as it goes, and forEach over a
            // map that its own callback changes can visit an entry that has already changed, or miss one that has not.
            // Through this class's own pause, not the model's, so an override of pauseSubscription runs no code under
            // the monitor. Every id is paused even when an earlier pause throws, and the first failure is thrown once
            // they all are
            for (String subscriptionId : idsThatAre(false)) {
                try {
                    // The executor thread removes a run without the monitor, and such a run has nothing left to pause
                    InternalSubscription pausedRun = pauseIfRunning(subscriptionId);
                    if (pausedRun != null) {
                        paused.put(subscriptionId, pausedRun);
                        closes.add(pendingClose(pausedRun::closeCursors));
                    }
                } catch (RuntimeException e) {
                    failures.add(e);
                }
            }
        }
        closes.forEach(Runnable::run);
        // One second for all of them together rather than one each
        long waitsUntil = System.nanoTime() + WAIT_FOR_A_RUNNING_ACTION.toNanos();
        paused.forEach((subscriptionId, internalSubscription) -> waitForTheActionOf(subscriptionId, internalSubscription, waitsUntil));
        throwTheFirstOf(failures);
    }

    /**
     * Takes the model's monitor itself while it resumes, and hands the resumed subscriptions to the executor and waits
     * for them without it.
     */
    public void start(boolean resumeSubscriptionsAutomatically) {
        Map<String, Resumed> resumed = new LinkedHashMap<>();
        List<RuntimeException> failures = new ArrayList<>();
        synchronized (monitor) {
            if (shutdown) {
                return;
            }
            running = true;
            if (resumeSubscriptionsAutomatically) {
                // A copy of the ids for the same reason as in stop(), since a resume changes each one from paused to
                // running as it goes. Through this class's own resume, not the model's, so an override of
                // resumeSubscription runs no code under the monitor, and a stop() that takes the monitor after this
                // block pauses every run resumed here
                for (String subscriptionId : idsThatAre(true)) {
                    resumed.put(subscriptionId, resumePaused(subscriptionId));
                }
            }
        }
        // Each from its own virtual thread, so an executor that runs a task on the thread that hands it over runs that
        // change stream there, and the runs after it are still handed over. A refused hand-off reaches the wait below
        // through the handle, which throws what the executor threw
        resumed.forEach((subscriptionId, run) -> Thread.ofVirtual().name("occurrent-start-" + subscriptionId).start(() -> {
            try {
                handOff(subscriptionId, run);
            } catch (RuntimeException e) {
                log.debug("The executor refused subscription {}, which start resumed.", subscriptionId, e);
            }
        }));
        // Waited for outside the monitor, so pause, cancel and subscriptionIds() answer while a change stream cannot open
        resumed.forEach((subscriptionId, run) -> {
            try {
                waitUntilStartedOrNoLongerRunning(subscriptionId, run);
            } catch (RuntimeException e) {
                failures.add(e);
            }
        });
        throwTheFirstOf(failures);
    }

    private void waitUntilStartedOrNoLongerRunning(String subscriptionId, Resumed resumed) {
        Subscription subscription = resumed.subscription();
        InternalSubscription internalSubscription = resumed.run();
        try {
            while (!subscription.waitUntilStarted(Duration.ofMillis(100))) {
                if (shutdown || runningRun(subscriptionId) != internalSubscription || internalSubscription.hasStoppedRestarting()) {
                    // Asked once more, since a refused or held run has recorded its failure by then, which the handle
                    // throws
                    subscription.waitUntilStarted(Duration.ZERO);
                    return;
                }
            }
        } catch (CancelledBeforeItStarted e) {
            // A subscription cancelled while start waited for it is no longer there to start, which is not a failure to start
        }
    }

    private static final class CancelledBeforeItStarted extends IllegalStateException {
        CancelledBeforeItStarted(String subscriptionId) {
            super("Subscription \"" + subscriptionId + "\" was cancelled before it started.");
        }
    }

    /**
     * {@code true} while {@code restartSubscriptionsOnChangeStreamHistoryLost} is off. The javadoc of
     * {@code deliversEveryEventInCommitOrder()} in {@code NativeMongoSubscriptionModel} and
     * {@code SpringMongoSubscriptionModel} says why.
     */
    public boolean deliversEveryEventInCommitOrder() {
        return !restartSubscriptionsOnChangeStreamHistoryLost;
    }

    public boolean isRunning() {
        return running;
    }

    public boolean isShutdown() {
        return shutdown;
    }

    public Set<String> subscriptionIds() {
        return Set.copyOf(held.keySet());
    }

    // Reads the one entry of the id without the model's monitor, so it waits for no pause, resume, start or stop
    public boolean isRunning(String subscriptionId) {
        return !shutdown && runningRun(subscriptionId) != null;
    }

    // The run a resume returned this handle for opens nothing more without another resume. A pause, a resume, a cancel
    // or a shutdown ended it, or its retry strategy gave up, which leaves it running until a pause and a resume. Asked
    // of a handle no resume returned, it answers for the running run, true once its retry strategy gave up
    public boolean hasStoppedOpening(String subscriptionId, Subscription resumed) {
        @Nullable InternalSubscription running = shutdown ? null : runningRun(subscriptionId);
        @Nullable InternalSubscription run = resumedRuns.get(resumed);
        if (run == null) {
            return running != null && running.hasStoppedRestarting();
        }
        return running != run || run.hasStoppedRestarting();
    }

    // Completes once every action call the subscription's runs had under way when called has returned, together with
    // what the run does after it, the checkpoint a wrapping model saves and the quiet position handed over. Never
    // blocks, and on the delivering thread completes once that call returns. Empty for an id the model doesn't hold
    public Optional<CompletableFuture<Void>> drained(String subscriptionId) {
        @Nullable Held entry = held.get(subscriptionId);
        if (entry == null) {
            return Optional.empty();
        }
        List<CompletableFuture<Void>> drains = new ArrayList<>();
        // A resume keeps the run it replaced until that run's call returned, and a call of any run before it can still
        // be under way
        for (InternalSubscription run = entry.run(); run != null; run = run.previous) {
            CompletableFuture<Void> drained = run.drained();
            if (!drained.isDone()) {
                drains.add(drained);
            }
        }
        // A new future, so a caller that completes or cancels it can't end the wait of another
        return Optional.of(CompletableFuture.allOf(drains.toArray(new CompletableFuture[0])));
    }

    // Reads the one entry of the id without the model's monitor, so it waits for no pause, resume, start or stop
    public boolean isPaused(String subscriptionId) {
        return !shutdown && pausedRun(subscriptionId) != null;
    }

    private boolean isKnown(String subscriptionId) {
        return held.containsKey(subscriptionId);
    }

    // A subscription's run, and whether it is paused
    private record Held(InternalSubscription run, boolean paused) {
        static Held running(InternalSubscription run) {
            return new Held(run, false);
        }

        static Held paused(InternalSubscription run) {
            return new Held(run, true);
        }
    }

    private record Reposition(StartAt requested, AtomicReference<StartAt> tracked) {
        private @Nullable Dynamic supplier() {
            return requested instanceof Dynamic dynamic && dynamic.function instanceof DynamicResume resume
                    ? resume.supplier() : null;
        }
    }

    private record ResumeReplacement(InternalSubscription paused, @Nullable Reposition pending, StartAt previousOpeningPosition,
                                     AtomicReference<StartAt> tracked) {
    }

    private record DynamicResume(Dynamic supplier, Function<SubscriptionModelContext, StartAt> useTracked,
                                 Consumer<Checkpoint> ignoredCheckpoint)
            implements Function<SubscriptionModelContext, @Nullable StartAt> {
        @Override
        public @Nullable StartAt apply(SubscriptionModelContext context) {
            return resolve(context, __ -> {});
        }

        private @Nullable StartAt resolve(SubscriptionModelContext context, Consumer<Dynamic> resolving) {
            StartAt position = supplier;
            while (position instanceof Dynamic dynamic) {
                resolving.accept(dynamic);
                position = dynamic.function.apply(context);
            }
            if (notAChangeStreamPosition(position) instanceof Checkpoint unreadable) {
                ignoredCheckpoint.accept(unreadable);
                return useTracked.apply(context);
            }
            return position;
        }
    }

    private @Nullable InternalSubscription runningRun(String subscriptionId) {
        Held current = held.get(subscriptionId);
        return current == null || current.paused() ? null : current.run();
    }

    private @Nullable InternalSubscription pausedRun(String subscriptionId) {
        Held current = held.get(subscriptionId);
        return current != null && current.paused() ? current.run() : null;
    }

    // A copy, so a caller can pause or resume each id as it goes
    private List<String> idsThatAre(boolean paused) {
        List<String> ids = new ArrayList<>();
        held.forEach((subscriptionId, current) -> {
            if (current.paused() == paused) {
                ids.add(subscriptionId);
            }
        });
        return ids;
    }

    // Removes the id only while it holds this run running
    private boolean removeRunning(String subscriptionId, InternalSubscription run) {
        return held.remove(subscriptionId, Held.running(run));
    }

    // Moves the id from running on this run to paused on it, in one write
    private boolean pauseRunning(String subscriptionId, InternalSubscription run) {
        return held.replace(subscriptionId, Held.running(run), Held.paused(run));
    }

    // Separates "no such subscription here" from "wrong state for this call", which a caller holding several models
    // needs in order to tell "keep looking" from "this is the owner and the answer is no".
    private void requireKnown(String subscriptionId) {
        if (!isKnown(subscriptionId)) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
    }

    /**
     * Resumes a paused subscription, at {@code repositionTo} when it is given and otherwise from the position the
     * subscription has read to. A {@code repositionTo} that is a checkpoint the change stream can't open at, such as
     * a catch-up's position ({@code GlobalCheckpoint}) or a time, resumes from the position the subscription has read
     * to as well, since opening the change stream at the present would skip what was written while it was paused. So
     * does a dynamic {@code repositionTo} each time it resolves to such a checkpoint.
     * <p>
     * Takes the model's monitor itself while it resumes, and hands the resumed run to the executor without it.
     */
    public Subscription resumeSubscription(String subscriptionId, @Nullable StartAt repositionTo) {
        Resumed resumed;
        synchronized (monitor) {
            resumed = resumed(subscriptionId, repositionTo);
        }
        handOff(subscriptionId, resumed);
        return resumed.subscription();
    }

    // What a resume returns, and the run it stands for
    private record Resumed(Subscription subscription, InternalSubscription run) {
    }

    // Called with the monitor held
    private Resumed resumePaused(String subscriptionId) {
        return resumed(subscriptionId, null);
    }

    // Called with the monitor held. Decides and replaces the paused run, and builds its handle, while the hand-off
    // waits until the monitor is released
    private Resumed resumed(String subscriptionId, @Nullable StartAt repositionTo) {
        if (shutdown) {
            throw new IllegalStateException(SubscriptionModel.class.getSimpleName() + " is shutdown");
        }
        requireKnown(subscriptionId);
        if (isRunning(subscriptionId)) {
            throw new SubscriptionAlreadyRunningException(subscriptionId);
        }

        InternalSubscription internalSubscription = pausedRun(subscriptionId);
        if (internalSubscription == null) {
            throw new SubscriptionNotRunningException(subscriptionId);
        }
        UnaryOperator<StartAt> reposition;
        try {
            reposition = repositioning(subscriptionId, repositionTo, internalSubscription.presentAtSubscribe);
        } catch (UnsupportedStartAtException refusal) {
            if (MongoCommons.isMissingStartPosition(refusal)) {
                internalSubscription.fixedResumeRefused();
            }
            throw refusal;
        }
        running = true;

        // Shares the same currentStartAt reference so a resume continues from the last change-stream document
        // read before the subscription was paused, not the original StartAt, unless repositionTo replaces it.
        InternalSubscription resumed = internalSubscription.replacedBy(reposition);
        // One write replaces the paused run with the resumed one, so the subscription is paused or running at every moment
        held.put(subscriptionId, Held.running(resumed));
        Subscription handle = model.subscription(subscriptionId, resumed.startedLatch, failureOf(subscriptionId, resumed));
        resumedRuns.put(handle, resumed);
        return new Resumed(handle, resumed);
    }

    // Without the monitor, since an executor that runs a task on the thread that hands it over runs the whole change
    // stream there. A pause, a stop or a cancel that comes first closes the run, and its task then opens nothing. A
    // hand-off the executor refuses for good puts the paused run back, unless a pause, a cancel or another resume
    // changed the subscription first
    private void handOff(String subscriptionId, Resumed resumed) {
        try {
            dispatchResume(subscriptionId, resumed.run());
        } catch (RuntimeException e) {
            resumedRuns.remove(resumed.subscription());
            restorePausedResume(subscriptionId, resumed.run(), e, false);
            throw e;
        }
    }

    private void dispatchResume(String subscriptionId, InternalSubscription resumed) {
        try {
            model.execute(() -> runUntilStopped(subscriptionId, resumed));
        } catch (RejectedExecutionException e) {
            if (model.executorIsShutDown()) {
                throw e;
            }
            log.warn("The executor has no thread for resumed subscription {}, so it is handed to the executor again until it takes it. The subscription counts as running meanwhile.", subscriptionId, e);
            Thread.ofVirtual().name("occurrent-resume-" + subscriptionId).start(() -> handToTheExecutorAgain(subscriptionId, resumed));
        }
    }

    // Replaces the position the subscription has read to with repositionTo, or keeps it when repositionTo is a
    // checkpoint the change stream can't open at. A dynamic repositionTo is resolved when the change stream opens, as
    // any dynamic position is, and the position it replaced stands in for it whenever it resolves to such a checkpoint,
    // with the present asked for at subscribe when that is the position the subscription was made with.
    private @Nullable UnaryOperator<StartAt> repositioning(String subscriptionId, @Nullable StartAt repositionTo, PresentAtSubscribe present) {
        if (repositionTo == null) {
            return null;
        }
        if (notAChangeStreamPosition(repositionTo) instanceof Checkpoint unreadable) {
            logResumingFromTheTrackedPosition(subscriptionId, unreadable);
            return null;
        }
        if (!(repositionTo instanceof Dynamic dynamic)) {
            return __ -> repositionTo;
        }
        return tracked -> StartAt.dynamic(new DynamicResume(dynamic, ctx -> {
            StartAt fallback = present.pinnedIfSubscribedAt(tracked);
            NoPositionAtThePresent noPosition = present.noPositionAt(tracked);
            if (noPosition == null) {
                return fallback;
            }
            // Opening at the present here would skip the position the original subscription tried to record.
            StartAt resolvedFallback = fallback.get(ctx);
            if (MongoCommons.opensAtThePresent(resolvedFallback)) {
                throw noPosition;
            }
            return requireNonNull(resolvedFallback);
        }, unreadable -> logResumingFromTheTrackedPosition(subscriptionId, unreadable)));
    }

    // The checkpoint in position when the change stream can't open at it and would open at the present instead
    private static @Nullable Checkpoint notAChangeStreamPosition(@Nullable StartAt position) {
        return position instanceof StartAtCheckpoint checkpoint && MongoCommons.opensAtThePresent(position) ? checkpoint.checkpoint : null;
    }

    private void logResumingFromTheTrackedPosition(String subscriptionId, Checkpoint unreadable) {
        log.info("Subscription {} resumes from its own position rather than at checkpoint {}, which is not a change stream position. Events that checkpoint already covers can be delivered again.",
                subscriptionId, unreadable.asString());
    }

    // With a backoff, until the executor takes the run, a pause or a cancel closes it, or the model or the executor
    // shuts down. A resume can come from a lease handover or from start(true), which nothing repeats, so a rejection
    // thrown to its caller would leave the subscription paused for good. If dispatch fails and this is still the
    // running attempt, the previous paused run is restored and only the failed attempt's handle throws.
    private void handToTheExecutorAgain(String subscriptionId, InternalSubscription resumed) {
        AtomicBoolean taken = new AtomicBoolean();
        try {
            HAND_TO_THE_EXECUTOR_AGAIN.onError((info, e) -> {
                if (info.getAttemptNumber() % REJECTIONS_BETWEEN_WARNINGS == 0) {
                    log.warn("The executor still has no thread for resumed subscription {} after {} tries, so it is handed to the executor again.", subscriptionId, info.getAttemptNumber(), e);
                }
            }).execute(() -> {
                if (!resumed.isIntentionallyClosed() && !shutdown) {
                    model.execute(() -> runUntilStopped(subscriptionId, resumed));
                    taken.set(true);
                }
            }, e -> e instanceof RejectedExecutionException && !resumed.isIntentionallyClosed() && !shutdown && !model.executorIsShutDown());
        } catch (RuntimeException e) {
            if (!shutdown) {
                restorePausedResume(subscriptionId, resumed, e, false);
            }
            log.debug("Stopped handing resumed subscription {} to the executor, since it was paused or cancelled, or the model or the executor shut down.", subscriptionId, e);
        } finally {
            if (!taken.get()) {
                resumed.stoppedRestarting();
            }
        }
    }

    /**
     * Pauses a subscription, and returns the close of its cursor followed by the wait for its action when that is
     * running. The model runs them once it has let go of its monitor, so a call for another subscription waits neither
     * for a close that waits for the server nor for the paused one's action. The wait returns once the action has, or
     * after a second, and at once when called from inside the action. A resume waits for the action with no deadline,
     * on the resumed run's own thread, before that run delivers anything.
     */
    public Runnable pauseSubscription(String subscriptionId) {
        if (shutdown) {
            throw new IllegalStateException(SubscriptionModel.class.getSimpleName() + " is shutdown");
        }
        requireKnown(subscriptionId);
        if (isPaused(subscriptionId)) {
            throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
        } else if (!isRunning(subscriptionId)) {
            throw new SubscriptionNotRunningException(subscriptionId);
        }

        InternalSubscription internalSubscription = pauseIfRunning(subscriptionId);
        if (internalSubscription == null) {
            return () -> {
            };
        }
        Runnable close = pendingClose(internalSubscription::closeCursors);
        return () -> {
            close.run();
            waitForTheActionOf(subscriptionId, internalSubscription, System.nanoTime() + WAIT_FOR_A_RUNNING_ACTION.toNanos());
        };
    }

    // Called with the monitor held. Changed to paused in one write before the run is marked closed, so the subscription
    // is running or paused at every moment. Returns the run it paused, whose cursors the caller closes once it has let
    // go of the monitor, or null when the subscription is paused or gone
    private @Nullable InternalSubscription pauseIfRunning(String subscriptionId) {
        AtomicReference<@Nullable InternalSubscription> toClose = new AtomicReference<>();
        held.computeIfPresent(subscriptionId, (__, current) -> {
            if (current.paused()) {
                return current;
            }
            toClose.set(current.run());
            return Held.paused(current.run());
        });
        InternalSubscription internalSubscription = toClose.get();
        if (internalSubscription != null) {
            internalSubscription.markClosed();
        }
        return internalSubscription;
    }

    private void waitForTheActionOf(String subscriptionId, InternalSubscription internalSubscription, long waitsUntil) {
        if (!internalSubscription.waitUntilNotDelivering(waitsUntil)) {
            log.debug("The action of subscription {} was still running when the pause stopped waiting for it.", subscriptionId);
        }
    }

    // The question to MongoDB for the position that fixes where a subscription started at the present opens.
    // One question shared by every run of the subscription, and never asked again, since a later answer would skip
    // what was written since the subscribe. When it ends without a position, because MongoDB gave none or asking it
    // failed, a run at the position the subscription was made with is refused once that position needs the present. A
    // subscribe on a stopped model, or one held paused, asks once on its own thread and nobody asks after it.
    // Otherwise the first run that gets to it asks, with the retry strategy. A pause doesn't stop it.
    static final class PresentAtSubscribe {
        private final StartAt subscribedAt;
        private final BiConsumer<PresentAtSubscribe, BooleanSupplier> question;
        private volatile @Nullable Checkpoint answer;
        // Never replaced, so every attempt at the present counts against the one budget of its retry strategy
        private final FutureTask<Void> asking;
        private volatile boolean cancelled;
        // Counted down once the subscribe's own attempt ends, so a run that a start or a resume opens meanwhile waits
        // for it rather than asking MongoDB too
        private final CountDownLatch attemptOfTheSubscribe;
        // Set when the subscribe's own attempt answered or failed at a dynamic position, so the question ends without
        // asking
        private volatile boolean endedByTheSubscribe;
        // Set when the question ended without a position, and kept, so the question isn't asked again
        private volatile @Nullable NoPositionAtThePresent noPosition;
        // Closed by a cancel, and not by a pause, which the question outlives
        final ReadOfThePresent readOfThePresent;

        PresentAtSubscribe(StartAt subscribedAt, Logger log, BiConsumer<PresentAtSubscribe, BooleanSupplier> question, boolean askedOnceByTheSubscribe) {
            this.subscribedAt = subscribedAt;
            this.question = question;
            this.readOfThePresent = new ReadOfThePresent(log);
            this.asking = newQuestion();
            this.attemptOfTheSubscribe = new CountDownLatch(askedOnceByTheSubscribe ? 1 : 0);
        }

        // The subscribe's one attempt, on its own thread, which ends the question. A failure at a fixed position is
        // thrown, since that position needs the present. A failure at a dynamic position is handed to failed and ends
        // the question without a position, since the position can resolve to a checkpoint. A run that a start or a
        // resume opens meanwhile waits for the attempt rather than asking too. A failure that is thrown, an Error, or
        // anything thrown by failed cancels the question first, so a run waiting for it stops rather than asking for
        // itself
        void askedOnce(Runnable attempt, Consumer<RuntimeException> failed) {
            try {
                if (cancelled) {
                    return;
                }
                try {
                    attempt.run();
                } catch (AttemptNotMade e) {
                    // Cancelled or shut down before MongoDB was asked, which ends the question as a cancel does
                    cancel();
                    return;
                } catch (RuntimeException e) {
                    if (!subscribedAt.isDynamic()) {
                        throw e;
                    }
                    failed.accept(e);
                    noPosition = new GaveUpOnThePresent("failed when it was subscribed", e);
                }
                endedByTheSubscribe = true;
                asking.run();
            } catch (RuntimeException | Error e) {
                cancel();
                throw e;
            } finally {
                attemptOfTheSubscribe.countDown();
            }
        }

        void answered(Checkpoint position) {
            answer = position;
        }

        boolean isTheAnswer(Checkpoint position) {
            return position == answer;
        }

        void gaveNoPosition(NoPositionAtThePresent refusal) {
            noPosition = refusal;
        }

        // Whether this is the answer the question got, rather than what a run that read for itself got
        boolean gave(NoPositionAtThePresent refusal) {
            return refusal == noPosition;
        }

        // Only for the position the subscription was made with, which the answer is for
        @Nullable NoPositionAtThePresent noPositionAt(StartAt position) {
            return position == subscribedAt ? noPosition : null;
        }

        // position set to open at the answer when it is the position the subscription was made with and opens at the
        // present, and position as it is otherwise
        StartAt pinnedIfSubscribedAt(StartAt position) {
            Checkpoint present = answer;
            return position == subscribedAt && present != null && needsThePresent(position) ? MongoCommons.pinnedTo(position, present) : position;
        }

        // Whether the answer can change where a run at position opens. Only the position the subscription was made with
        // takes it, as it is or as what a dynamic position a resume gave falls back to. A resume's own position and a
        // restart from the present after a loss of history don't
        boolean isUsedAt(StartAt position) {
            return needsThePresent(subscribedAt) && (position == subscribedAt || position.isDynamic());
        }

        // Without an interrupt, since the question runs on an executor thread that a later task reuses, and some
        // executors don't clear the interrupt between tasks. A read still open is closed by closeCursor(), since closing
        // it waits for the server
        void markCancelled() {
            cancelStarted();
            asking.cancel(false);
            readOfThePresent.markClosed();
        }

        void closeCursor() {
            readOfThePresent.closeCursor();
        }

        // For a caller that doesn't hold the model's monitor
        void cancel() {
            markCancelled();
            closeCursor();
        }

        // Set as a cancel or a shutdown starts, inside the map update for the id and before any cursor closes, so an
        // attempt that tests it from then on asks MongoDB nothing and refuseStart(..) refuses no run for the give-up it
        // causes. The question itself is cancelled by markCancelled()
        void cancelStarted() {
            cancelled = true;
        }

        // Asks here when nobody has yet, and otherwise waits for the answer, so the change stream never opens later
        // than the position it records. A run closed meanwhile stops waiting and frees its thread, and the question goes
        // on without it. False when the run was closed or the question cancelled first. Since the question isn't asked
        // again, every open run that waits for it after the retry strategy gave up has that GaveUpOnThePresent thrown,
        // and every run after MongoDB gave no position, or after the subscribe's attempt failed at a dynamic position,
        // has that one thrown, also a run that came after the question ended.
        boolean awaitedBy(InternalSubscription run) {
            boolean attemptOfTheSubscribeEndedBeforeThisRun = attemptOfTheSubscribe.getCount() == 0;
            if (!attemptOfTheSubscribeEnded(run)) {
                return false;
            }
            FutureTask<Void> current = asking;
            boolean answeredBeforeThisRun = attemptOfTheSubscribeEndedBeforeThisRun && current.isDone();
            current.run();
            while (true) {
                try {
                    current.get(100, MILLISECONDS);
                    NoPositionAtThePresent given = noPosition;
                    if (given != null) {
                        throw given;
                    }
                    if (!answeredBeforeThisRun) {
                        run.answerCameWhileItWaited();
                    }
                    return true;
                } catch (TimeoutException e) {
                    if (run.isIntentionallyClosed()) {
                        return false;
                    }
                } catch (CancellationException e) {
                    return false;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                } catch (ExecutionException e) {
                    if (run.isIntentionallyClosed()) {
                        return false;
                    }
                    if (e.getCause() instanceof Error error) {
                        throw error;
                    }
                    // Recorded by the question as it gave up, so presentToOpenAt finds the same one
                    throw requireNonNull(noPosition);
                }
            }
        }

        // False when the run was closed or the thread interrupted before the subscribe's attempt ended, or when the
        // question was cancelled, as a subscribe that throws cancels it before the attempt ends. An attempt that has
        // ended, or that was never made, isn't waited for, so a run whose thread is interrupted goes on as it would
        // without the attempt
        boolean subscribeSucceededFor(InternalSubscription run) {
            boolean ended = attemptOfTheSubscribe.getCount() == 0 || attemptOfTheSubscribeEnded(run);
            return ended && !cancelled;
        }

        boolean isCancelled() {
            return cancelled;
        }

        // False when the run was closed, the question cancelled or the thread interrupted before the attempt ended
        private boolean attemptOfTheSubscribeEnded(InternalSubscription run) {
            while (true) {
                try {
                    if (attemptOfTheSubscribe.await(100, MILLISECONDS)) {
                        return true;
                    }
                    if (cancelled || run.isIntentionallyClosed()) {
                        return false;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
        }

        private FutureTask<Void> newQuestion() {
            return new FutureTask<>(() -> {
                if (endedByTheSubscribe) {
                    return;
                }
                try {
                    question.accept(this, () -> cancelled);
                } catch (RuntimeException e) {
                    noPosition = new GaveUpOnThePresent("failed until its retry strategy gave up", e);
                    throw e;
                }
            }, null);
        }
    }

    private enum Waited {RETURNED, STILL_DELIVERING, CLOSED}

    // The cursor of a read of the present while it is open, so a pause, a cancel or a shutdown that closes the owner of
    // the read closes the cursor too. A read that opens once the owner is marked closed is refused. One read at a time
    // per owner, since a run reads on its own thread and the question at the subscribe asks once at a time
    private static final class ReadOfThePresent {
        private final Logger log;
        private @Nullable MongoChangeStreamCursor<ChangeStreamDocument<Document>> open;
        private boolean closed;

        ReadOfThePresent(Logger log) {
            this.log = log;
        }

        synchronized boolean opened(MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor) {
            if (closed) {
                return false;
            }
            open = cursor;
            return true;
        }

        synchronized void ended(MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor) {
            if (open == cursor) {
                open = null;
            }
        }

        // Refuses every read that opens from here on, and waits for nothing
        synchronized void markClosed() {
            closed = true;
        }

        // Closes the cursor outside the lock, since closing it waits for the server
        void closeCursor() {
            MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor;
            synchronized (this) {
                cursor = open;
                open = null;
            }
            if (cursor == null) {
                return;
            }
            try {
                cursor.close();
            } catch (Exception e) {
                log.debug("Failed to close the change stream read to record the present, this can happen if the connection was already closed.", e);
            }
        }
    }

    // What a read of the present throws when MongoDB gives no position to record. Private, so an action or a dynamic
    // position can't throw it
    private static class NoPositionAtThePresent extends RuntimeException {
        NoPositionAtThePresent(String what) {
            super(what);
        }

        NoPositionAtThePresent(String what, Throwable cause) {
            super(what, cause);
        }

        UnsupportedStartAtException refusalOf(String subscriptionId, StartAt position) {
            return refusal(position, "MongoDB gave neither an operation time nor a change stream position, so subscription \""
                    + subscriptionId + "\" can't start at the present. Subscribe it at a checkpoint instead, such as a "
                    + MongoOperationTimeCheckpoint.class.getSimpleName() + " for the time to start from.");
        }

        // For a subscription the model keeps paused, whose id a subscribe at a checkpoint can't take
        UnsupportedStartAtException heldRefusalOf(String subscriptionId, StartAt position) {
            return refusal(position, "MongoDB gave neither an operation time nor a change stream position, so subscription \""
                    + subscriptionId + "\" can't start at the present. It is paused, and resuming it asks MongoDB again.");
        }

        private UnsupportedStartAtException refusal(StartAt position, String message) {
            UnsupportedStartAtException refusal = new UnsupportedStartAtException(position, message);
            refusal.initCause(this);
            return refusal;
        }
    }

    // The answer of a question for the present that asking MongoDB failed, when the retry strategy gave up or the
    // subscribe's one attempt at a dynamic position failed. The question isn't asked again, since a later answer would
    // skip what was written since the subscribe
    private static final class GaveUpOnThePresent extends NoPositionAtThePresent {
        private final String how;

        GaveUpOnThePresent(String how, Throwable lastError) {
            super("Asking MongoDB where the present is " + how + ".", lastError);
            this.how = how;
        }

        // With the last error as its cause
        @Override
        UnsupportedStartAtException refusalOf(String subscriptionId, StartAt position) {
            UnsupportedStartAtException refusal = new UnsupportedStartAtException(position, "Asking MongoDB where the present is for subscription \""
                    + subscriptionId + "\" " + how + ", so it can't start at the present it was subscribed at. Subscribe it again once MongoDB can be reached.");
            refusal.initCause(getCause());
            return refusal;
        }
    }

    // A new exception for every handle that throws the refusal, with the refusal as its cause. start(true) adds the
    // failures after the first to it as suppressed, and those would otherwise show up in what every other handle throws
    private static UnsupportedStartAtException copyOf(UnsupportedStartAtException refusal) {
        String message = requireNonNull(refusal.getMessage());
        UnsupportedStartAtException copy = refusal instanceof StartPositionLostException lost
                ? new StartPositionLostException(lost.startAt(), lost.lostFrom().orElse(null), message)
                : new UnsupportedStartAtException(refusal.startAt(), message);
        copy.initCause(refusal);
        return copy;
    }

    // The answer of the handle subscribe returns. The first run that opens releases the waiters. A refusal of any run,
    // also one after a run started, is the answer from then on, since the model forgot the subscription
    private static final class FirstStart {
        final CountDownLatch latch = new CountDownLatch(1);
        private volatile boolean started;
        private final AtomicReference<@Nullable UnsupportedStartAtException> refusal = new AtomicReference<>();
        // The refusal of a run held paused, with the number of that run. Unlike a refusal it gives way to a later run
        // that starts, since the subscription stays known and a resume can start it
        private volatile @Nullable Hold hold;
        // Set once a cancel or a shutdown replaced the hold of a subscription that never started
        private boolean cancelledWhileHeld;
        // The first run whose waiters a cancel found unanswered, 0 for one that never started. Set once, before the
        // waiters are released, so they find it
        private volatile @Nullable Integer cancelledFromRun;
        private volatile @Nullable String cancelledSubscriptionId;
        // The started latch of each run a resume made, until that run or a later one starts or fails. A run paused
        // before it started never releases its own latch, so the handle the resume returned for it waits for a later
        // run, as the handle subscribe returned does
        private final NavigableMap<Integer, CountDownLatch> runsNotYetAnswered = new TreeMap<>();

        synchronized void resumed(int run, CountDownLatch startedLatch) {
            runsNotYetAnswered.put(run, startedLatch);
        }

        synchronized void forgetResume(int run) {
            runsNotYetAnswered.remove(run);
        }

        // A run that recorded a failure releases the waiters itself, once the id is free. So a run that starts after
        // that, such as an older run a resume replaced, releases nobody, and the monitor makes that one decision with
        // recordFailure
        synchronized void started(int run) {
            hold = null;
            started = true;
            if (refusal.get() == null) {
                latch.countDown();
                answerRunsUpTo(run);
            }
        }

        // The waiters of each released run then find the failure, or the hold when it is for that run or a later one
        synchronized void failed(int run) {
            latch.countDown();
            answerRunsUpTo(run);
        }

        private void answerRunsUpTo(int run) {
            NavigableMap<Integer, CountDownLatch> answered = runsNotYetAnswered.headMap(run, true);
            answered.values().forEach(CountDownLatch::countDown);
            answered.clear();
        }

        synchronized void recordFailure(UnsupportedStartAtException failure) {
            refusal.compareAndSet(null, failure);
        }

        // Records the hold only. The run is answered by failed(run) once it is paused, both under the monitor of
        // ChangeStreamSubscriptions, which a cancel takes too, so no cancel comes between a wait that reads the hold and
        // the run being answered, and no cancel counts a run whose waiter saw the hold as unanswered
        synchronized void recordHeld(UnsupportedStartAtException refusal, int run) {
            hold = new Hold(refusal, run);
        }

        // A cancel or a shutdown ends a hold, since no resume can start the subscription any more. One that had
        // started answers true again, as after a stop. One that never started goes on throwing, since its waiters were
        // given the hold already, now with what a caller can still do
        //
        // Nothing can start the subscription once it is cancelled, so every waiter that no run answered is released
        // here, without waiting for the reader to reach failed(..). Released last, once the hold and the cancel are
        // final, so a released waiter reads its answer only once
        synchronized void cancelled(String subscriptionId) {
            recordCancel(subscriptionId);
            endHold(subscriptionId);
            latch.countDown();
            answerRunsUpTo(Integer.MAX_VALUE);
        }

        private void endHold(String subscriptionId) {
            Hold heldFor = hold;
            if (heldFor == null || cancelledWhileHeld) {
                return;
            }
            if (started) {
                hold = null;
                return;
            }
            UnsupportedStartAtException cancelled = new UnsupportedStartAtException(heldFor.refusal.startAt(), "Subscription \"" + subscriptionId
                    + "\" was cancelled while it was held paused, before it started. Subscribe again with the same id to start it.");
            cancelled.initCause(heldFor.refusal);
            hold = new Hold(cancelled, heldFor.run);
            cancelledWhileHeld = true;
        }

        // Every waiter that no run answered is told it was cancelled rather than started, the held run's too when the
        // cancel comes before failed(..). A waiter of a run that started keeps its answer, and so does one whose run
        // failed(..) answered with the hold before the cancel
        private void recordCancel(String subscriptionId) {
            if (cancelledFromRun == null) {
                // The id first, since a timed wait can read the run before the latch is released
                cancelledSubscriptionId = subscriptionId;
                if (!started) {
                    cancelledFromRun = 0;
                } else if (!runsNotYetAnswered.isEmpty()) {
                    cancelledFromRun = runsNotYetAnswered.firstKey();
                }
            }
        }

        @Nullable RuntimeException failure(int run) {
            UnsupportedStartAtException refused = refusal.get();
            if (refused != null) {
                return copyOf(refused);
            }
            Hold heldFor = hold;
            if (heldFor != null && heldFor.run >= run) {
                return copyOf(heldFor.refusal);
            }
            Integer cancelledFrom = cancelledFromRun;
            return cancelledFrom == null || run < cancelledFrom ? null
                    : new CancelledBeforeItStarted(String.valueOf(cancelledSubscriptionId));
        }

        private record Hold(UnsupportedStartAtException refusal, int run) {
        }

        boolean hasStarted() {
            return started && refusal.get() == null;
        }
    }

    // One run of a subscription, from a subscribe or a resume until a pause, a cancel or a shutdown closes it. A
    // restart after an error reuses the same run, and a resume starts a new one, so a closed run never opens a change
    // stream again.
    private static class InternalSubscription {
        private final Logger log;
        // Kept so a resume reuses the pipeline built when subscribing, rather than deriving the same one again from the
        // same filter.
        private final List<Bson> pipeline;
        final CountDownLatch startedLatch = new CountDownLatch(1);
        // Set when this run failed for good or is held paused, before startedLatch is released when it hadn't started
        private volatile @Nullable UnsupportedStartAtException startFailure;
        private volatile @Nullable RuntimeException resumeFailure;
        // Set when this run is held paused, and never cleared, since a resume replaces the run
        private volatile @Nullable UnsupportedStartAtException heldFor;
        // Shared by every run of the subscription
        final FirstStart firstStart;
        // 0 for the run a subscribe made, and one more than the run it replaced for a run a resume made
        final int number;
        private final CountDownLatch stoppedRestartingLatch = new CountDownLatch(1);
        final AtomicReference<StartAt> currentStartAt;
        // Shared by every run of the subscription, so a resume keeps it
        final RefusedResumeTokens refusedResumeTokens;
        // Shared by every run of the subscription
        final PresentAtSubscribe presentAtSubscribe;
        final Consumer<CloudEvent> action;
        private volatile boolean intentionallyClosed = false;
        // Not a monitor, since a pause waits on it for the action to return
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition stoppedDelivering = lock.newCondition();
        // Set under lock once a resume has created the next run of the subscription
        private boolean replaced;
        // The position an action on this run can advance while a replacement tries to open.
        private @Nullable AtomicReference<StartAt> fallbackForReplacement;
        // A plain resume after refusal reads this checkpoint once the earlier actions have returned.
        private @Nullable AtomicReference<StartAt> recoveryPosition;
        // Set under lock by a cancel or a shutdown
        private boolean cancelled;
        // Read and written under lock. The cursor the current attempt delivers from, and the thread running the action
        // or handing over a quiet position right now.
        private @Nullable MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor;
        private @Nullable Thread delivering;
        // Read and written under lock. Created by the first drained() during a delivery, completed when it ends
        private @Nullable CompletableFuture<Void> drainedFuture;
        // The run a resume replaced to create this run, until this run has waited for it and every run before it to
        // stop delivering
        private volatile @Nullable InternalSubscription previous;
        private @Nullable Reposition reposition;
        // A history-loss retry can finish waiting for earlier deliveries before it opens a cursor.
        private @Nullable ResumeReplacement resumeReplacement;
        // The read this run makes of the present for itself, as a resume or a restart from the present does
        final ReadOfThePresent readOfThePresent;
        // Set when the answer to the subscribe's question for the present came while this run waited for it, and
        // taken by the run's first open, so a retry that opens later doesn't count that answer as still in the oplog
        private final AtomicBoolean answerItWaitedFor = new AtomicBoolean();

        private InternalSubscription(Logger log, AtomicReference<StartAt> currentStartAt, RefusedResumeTokens refusedResumeTokens, Consumer<CloudEvent> action, List<Bson> pipeline,
                                     PresentAtSubscribe presentAtSubscribe, FirstStart firstStart, int number) {
            this.number = number;
            this.log = log;
            this.readOfThePresent = new ReadOfThePresent(log);
            this.pipeline = pipeline;
            this.currentStartAt = currentStartAt;
            this.refusedResumeTokens = refusedResumeTokens;
            this.presentAtSubscribe = presentAtSubscribe;
            this.action = action;
            this.firstStart = firstStart;
        }

        void answerCameWhileItWaited() {
            answerItWaitedFor.set(true);
        }

        boolean tookTheAnswerItWaitedFor() {
            return answerItWaitedFor.getAndSet(false);
        }

        // Under the same lock as recordReadPosition, so the fallback starts at the last position this run reached.
        InternalSubscription replacedBy(@Nullable UnaryOperator<StartAt> changePosition) {
            lock.lock();
            try {
                replaced = true;
                // In one step, since the operation time asked for at subscribe can be recorded meanwhile
                Reposition pending = reposition;
                AtomicReference<StartAt> tracked = pending == null ? recoveryPosition : pending.tracked();
                AtomicReference<StartAt> fallback = tracked;
                StartAt beforeResume = changePosition == null ? currentStartAt.get()
                        : currentStartAt.getAndUpdate(position -> changePosition.apply(fallback == null ? position : fallback.get()));
                if (tracked == null) {
                    tracked = new AtomicReference<>(beforeResume);
                    fallbackForReplacement = tracked;
                }
                InternalSubscription next = new InternalSubscription(log, currentStartAt, refusedResumeTokens, action, pipeline, presentAtSubscribe, firstStart, number + 1);
                if (changePosition == null) {
                    // A plain resume can inherit a reposition that was paused before it opened.
                    next.reposition = pending;
                    next.recoveryPosition = recoveryPosition;
                } else {
                    next.reposition = new Reposition(currentStartAt.get(), tracked);
                }
                next.resumeReplacement = new ResumeReplacement(this, pending, beforeResume, tracked);
                next.previous = this;
                firstStart.resumed(next.number, next.startedLatch);
                return next;
            } finally {
                lock.unlock();
            }
        }

        private boolean isRepositioning() {
            return reposition != null;
        }

        private boolean inheritedPendingReposition() {
            return reposition != null && resumeReplacement != null && reposition == resumeReplacement.pending();
        }

        private @Nullable StartAt resolve(StartAt tracked, SubscriptionModelContext context, AtomicBoolean attemptedPendingRequest) {
            attemptedPendingRequest.set(false);
            ResumeReplacement replacement = resumeReplacement;
            Reposition pending = replacement == null ? null : replacement.pending();
            if (pending == null) {
                return tracked.get(context);
            }
            if (inheritedPendingReposition()) {
                attemptedPendingRequest.set(true);
                return tracked.get(context);
            }
            Dynamic pendingSupplier = pending.supplier();
            if (pendingSupplier != null && tracked instanceof Dynamic dynamic && dynamic.function instanceof DynamicResume resume) {
                return resume.resolve(context, supplier -> {
                    if (supplier.function == pendingSupplier.function) {
                        attemptedPendingRequest.set(true);
                    }
                });
            }
            return tracked.get(context);
        }

        void restoreAfterRefusedResume(ResumeReplacement replacement, boolean attemptedPendingRequest) {
            lock.lock();
            try {
                replaced = false;
                Reposition pending = replacement.pending();
                if (pending != null && !attemptedPendingRequest) {
                    currentStartAt.set(replacement.previousOpeningPosition());
                } else {
                    AtomicReference<StartAt> tracked = replacement.tracked();
                    currentStartAt.set(presentAtSubscribe.pinnedIfSubscribedAt(tracked.get()));
                    reposition = null;
                    recoveryPosition = tracked;
                }
            } finally {
                lock.unlock();
            }
        }

        void fixedResumeRefused() {
            lock.lock();
            try {
                if (recoveryPosition == null && !isRepositioning()) {
                    fallbackForReplacement = new AtomicReference<>(currentStartAt.get());
                    recoveryPosition = fallbackForReplacement;
                }
            } finally {
                lock.unlock();
            }
        }

        private boolean useRecoveryPosition() {
            lock.lock();
            try {
                if (intentionallyClosed) {
                    return false;
                }
                currentStartAt.set(presentAtSubscribe.pinnedIfSubscribedAt(requireNonNull(recoveryPosition).get()));
                recoveryPosition = null;
                return true;
            } finally {
                lock.unlock();
            }
        }

        // Waits, with no deadline, until no run this run replaced is delivering, so the action is never called while a
        // call from an earlier run still runs. It checks every earlier run, since a run replaced while it waited never
        // delivered, and the call that still runs can belong to any run before it. A run lets go of the runs it
        // replaced once its wait succeeds. A run closed while it waits keeps them, and so does one closed or refused
        // before it gets to the wait, so each pause and resume while one call stays stuck, or while MongoDB can't be
        // reached, adds a run to the chain until a wait succeeds. False when this run is closed while it waits, so a
        // pause or a cancel frees its thread. An interrupt is set again and thrown as the driver throws one from an
        // interrupted read of the change stream, so the run's retry strategy handles it as it handles that read
        boolean waitForThePreviousRuns(String subscriptionId) {
            // Set when the wait first finds a call still running, so the first warning is logged once
            @Nullable Long waitingSince = null;
            // Kept across the runs of the chain, so a chain of stuck calls doesn't start the doubling again at each one
            Duration untilTheNextWarning = FIRST_STILL_WAITING_WARNING_AFTER;
            try {
                for (InternalSubscription run = previous; run != null; run = run.previous) {
                    if (waitingSince == null && run.isDelivering()) {
                        waitingSince = System.nanoTime();
                        // Counts as started, since only an action call from before the pause holds it back. A run that lost
                        // its history as it opened waits here before it started, and that call can be the one waiting
                        // for it to start
                        started();
                        log.warn("Subscription {} waits for an action call of a run it replaced to return before it goes on. The call hasn't returned since the subscription was paused. It waits with no deadline, and a pause or a cancel of the subscription ends the wait.", subscriptionId);
                    }
                    while (true) {
                        Waited waited = run.awaitNotDeliveringUnlessClosed(this, untilTheNextWarning);
                        if (waited == Waited.CLOSED) {
                            return false;
                        } else if (waited == Waited.RETURNED) {
                            break;
                        }
                        if (waitingSince == null) {
                            waitingSince = System.nanoTime();
                        }
                        log.warn("Subscription {} still waits for an action call of a run it replaced to return, after {} ms. A pause or a cancel of the subscription ends the wait.", subscriptionId, Duration.ofNanos(System.nanoTime() - waitingSince).toMillis());
                        Duration doubled = untilTheNextWarning.multipliedBy(2);
                        untilTheNextWarning = doubled.compareTo(LONGEST_BETWEEN_STILL_WAITING_WARNINGS) < 0 ? doubled : LONGEST_BETWEEN_STILL_WAITING_WARNINGS;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new MongoInterruptedException("Subscription " + subscriptionId + " was interrupted while it waited for an action call of a run it replaced.", e);
            }
            previous = null;
            if (waitingSince != null) {
                log.warn("Subscription {} waited {} ms for an action call of a run it replaced to return, and goes on.", subscriptionId, Duration.ofNanos(System.nanoTime() - waitingSince).toMillis());
            }
            return true;
        }

        private boolean isDelivering() {
            lock.lock();
            try {
                return delivering != null;
            } finally {
                lock.unlock();
            }
        }

        // The waiter's flag is read under this run's lock, and markClosed() of the waiter signals under it after setting
        // the flag, so the waiter either sees the flag or is already waiting when the signal comes
        private Waited awaitNotDeliveringUnlessClosed(InternalSubscription waiter, Duration atMost) throws InterruptedException {
            lock.lock();
            try {
                long remaining = atMost.toNanos();
                while (delivering != null) {
                    if (waiter.intentionallyClosed) {
                        return Waited.CLOSED;
                    }
                    if (remaining <= 0) {
                        return Waited.STILL_DELIVERING;
                    }
                    remaining = stoppedDelivering.awaitNanos(remaining);
                }
                return Waited.RETURNED;
            } finally {
                lock.unlock();
            }
        }

        private void wakeWaiters() {
            lock.lock();
            try {
                stoppedDelivering.signalAll();
            } finally {
                lock.unlock();
            }
        }

        // False when this was closed while the change stream opened, and the caller then closes the cursor itself. Records
        // where it opened under the same lock as a pause, so a resume that repositions comes after it
        boolean opened(MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor, OpenedAt openedAt) {
            lock.lock();
            try {
                if (intentionallyClosed) {
                    return false;
                }
                this.cursor = cursor;
                MongoCommons.recordWhereItOpened(openedAt, currentStartAt::compareAndSet);
                reposition = null;
                resumeReplacement = null;
                return true;
            } finally {
                lock.unlock();
            }
        }

        // A paused opening cannot pin the present after a later refusal restores the same request.
        boolean pinOpeningPosition(StartAt expected, StartAt pinned) {
            lock.lock();
            try {
                return intentionallyClosed || currentStartAt.compareAndSet(expected, pinned);
            } finally {
                lock.unlock();
            }
        }

        // False when this run was closed, and what the read returned is then left to a resume. Under the same lock as
        // markClosed(), so a pause that saw nothing being delivered is never followed by a delivery on this run.
        boolean startDelivering() {
            lock.lock();
            try {
                if (intentionallyClosed) {
                    return false;
                }
                delivering = Thread.currentThread();
                return true;
            } finally {
                lock.unlock();
            }
        }

        void stoppedDelivering() {
            CompletableFuture<Void> drained;
            lock.lock();
            try {
                delivering = null;
                drained = drainedFuture;
                drainedFuture = null;
                stoppedDelivering.signalAll();
            } finally {
                lock.unlock();
            }
            if (drained != null) {
                drained.complete(null);
            }
        }

        // Completes once the action running on this run when called has returned, at once when none is running
        CompletableFuture<Void> drained() {
            lock.lock();
            try {
                if (delivering == null) {
                    return CompletableFuture.completedFuture(null);
                }
                if (drainedFuture == null) {
                    drainedFuture = new CompletableFuture<>();
                }
                return drainedFuture;
            } finally {
                lock.unlock();
            }
        }

        // False once a resume has created the next run or a cancel has ended the subscription. A pause alone leaves it
        // true, since the subscription is still on this run until it is resumed
        boolean isCurrent() {
            lock.lock();
            try {
                return !replaced && !cancelled;
            } finally {
                lock.unlock();
            }
        }

        // A completed action can advance the paused run's fallback while its replacement is opening.
        void recordReadPosition(StartAt position) {
            lock.lock();
            try {
                if (!replaced) {
                    currentStartAt.set(position);
                }
                if (fallbackForReplacement != null) {
                    fallbackForReplacement.set(position);
                }
            } finally {
                lock.unlock();
            }
        }

        // A resume that replaced this run keeps the position it set
        void movedUnlessReplacedTo(StartAt position) {
            lock.lock();
            try {
                if (!replaced) {
                    currentStartAt.set(position);
                }
            } finally {
                lock.unlock();
            }
        }

        // False when this run was closed, and the position is then left as it is
        boolean movedWhileOpenTo(StartAt position) {
            lock.lock();
            try {
                if (intentionallyClosed) {
                    return false;
                }
                currentStartAt.set(position);
                return true;
            } finally {
                lock.unlock();
            }
        }

        // Under the lock markClosed() takes, so a run is either closed before it counts as started or counts as started
        // before it is closed. A closed run doesn't count, since a pause, a resume or a cancel decides what follows. So
        // only the run a subscribe or the last resume made clears a hold, since a resume replaces a closed run only. It
        // also answers the handles a resume returned for the runs before it that were closed before they started
        void started() {
            lock.lock();
            try {
                if (intentionallyClosed) {
                    return;
                }
                firstStart.started(number);
                startedLatch.countDown();
            } finally {
                lock.unlock();
            }
        }

        // Only for a run that is still in the map, so a pause or a resume can't come after it. Also after the run
        // started, since a loss of history on a later read refuses it too, and a handle that answered it started then
        // throws the refusal from its next wait on
        void recordFailureToStart(UnsupportedStartAtException failure) {
            startFailure = failure;
            firstStart.recordFailure(failure);
        }

        // As recordFailureToStart, for a run held paused, whose refusal a later run of the subscription can override by
        // starting. Recorded before the run is paused, so a start(true) that finds the run gone reads the refusal, and
        // released by releaseHeld once it is paused, so a waiter it releases finds the run paused
        void recordHeld(UnsupportedStartAtException refusal) {
            heldFor = refusal;
            startFailure = refusal;
            firstStart.recordHeld(refusal, number);
        }

        void releaseHeld() {
            firstStart.failed(number);
        }

        // The refusal itself, or a copy made of it
        boolean isHeldFor(UnsupportedStartAtException refusal) {
            UnsupportedStartAtException held = heldFor;
            return held != null && (refusal == held || refusal.getCause() == held);
        }

        // Does nothing for a run that recorded no failure, because it had started or something else took it out of the map
        // first. The run is answered before its latch is released, so a handle released by the latch never reads the
        // hold while a cancel can still count the run as unanswered
        void releaseWaitersOfAFailedStart() {
            if (startFailure != null) {
                firstStart.failed(number);
                startedLatch.countDown();
            }
        }

        void stopped() {
            lock.lock();
            try {
                cursor = null;
            } finally {
                lock.unlock();
            }
        }

        void stoppedRestarting() {
            stoppedRestartingLatch.countDown();
        }

        boolean hasStoppedRestarting() {
            return stoppedRestartingLatch.getCount() == 0;
        }

        boolean isIntentionallyClosed() {
            return intentionallyClosed;
        }

        // Only for what is being delivered, not for a read waiting on the server, which returns on its own once
        // maxAwaitTime has passed and then delivers nothing since this run is closed. Not when the action itself
        // pauses, since it cannot return while it waits. An interrupt doesn't end the wait, since the pause must finish
        // moving the subscription, and is set again on the thread afterwards
        boolean waitUntilNotDelivering(long deadlineNanos) {
            boolean interrupted = false;
            lock.lock();
            try {
                if (delivering == Thread.currentThread()) {
                    return true;
                }
                while (delivering != null) {
                    long remaining = deadlineNanos - System.nanoTime();
                    if (remaining <= 0) {
                        return false;
                    }
                    try {
                        stoppedDelivering.awaitNanos(remaining);
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                return true;
            } finally {
                lock.unlock();
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        // Unlike a pause, a cancel or a shutdown also stops an outstanding question for the present, since nothing
        // opens after it
        // The waiters are released before any cursor is closed, since a close waits for the server and the waiters must
        // not. Returns the close of the cursors, which a caller holding the model's monitor runs once it has let go of it
        Runnable cancel(String subscriptionId) {
            publishCancel(subscriptionId);
            try {
                markClosed();
            } finally {
                presentAtSubscribe.markCancelled();
            }
            return () -> {
                try {
                    closeCursors();
                } finally {
                    presentAtSubscribe.closeCursor();
                }
            };
        }

        // Marks the run closed under the lock started() shares, then releases the waiters no run answered. It never
        // waits for the server, so a shutdown runs it for every subscription before it closes any. A second call changes
        // nothing. The question for the present is marked first, so a subscribe that reaches its attempt from here on
        // asks MongoDB nothing
        void publishCancel(String subscriptionId) {
            presentAtSubscribe.cancelStarted();
            lock.lock();
            try {
                cancelled = true;
                intentionallyClosed = true;
            } finally {
                lock.unlock();
            }
            firstStart.cancelled(subscriptionId);
        }

        // Marked before closing so the change-stream error this deliberately triggers is recognized as benign
        // (pause/cancel/shutdown) rather than an unexpected failure that should restart the subscription. Waits for
        // nothing, so it runs under the model's monitor, and closeCursors() runs once the monitor is let go of. From
        // here on the run delivers nothing and opens no cursor
        void markClosed() {
            lock.lock();
            try {
                intentionallyClosed = true;
            } finally {
                lock.unlock();
            }
            // Ends this run's wait for the runs it replaced, which no longer matters once it delivers nothing
            for (InternalSubscription run = previous; run != null; run = run.previous) {
                run.wakeWaiters();
            }
            readOfThePresent.markClosed();
        }

        // Without the model's monitor, since closing a cursor waits for the server. A cursor the run's own thread has
        // already let go of is closed by that thread
        void closeCursors() {
            MongoChangeStreamCursor<ChangeStreamDocument<Document>> openCursor;
            lock.lock();
            try {
                openCursor = cursor;
            } finally {
                lock.unlock();
            }
            readOfThePresent.closeCursor();
            if (openCursor == null) {
                return;
            }
            try {
                openCursor.close();
            } catch (Exception e) {
                log.error("Failed to cancel subscription, this might happen if Mongo connection has been shutdown", e);
            }
        }
    }

    @Override
    public String toString() {
        return "runningSubscriptions=" + idsThatAre(false) + ", pausedSubscriptions=" + idsThatAre(true) + ", shutdown=" + shutdown + ", running=" + running;
    }
}

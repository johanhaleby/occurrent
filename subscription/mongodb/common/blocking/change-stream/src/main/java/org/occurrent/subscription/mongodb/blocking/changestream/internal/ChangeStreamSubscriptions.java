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
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions.HistoryLossListener;
import org.occurrent.subscription.api.blocking.QuietPositionReportingSubscriptions.QuietPositionListener;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions.StartRefusalListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCloudEventsToJsonDeserializer;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.subscription.mongodb.internal.MongoCommons.FellBack;
import org.occurrent.subscription.mongodb.internal.MongoCommons.OpenedAt;
import org.slf4j.Logger;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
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
 * {@link #ChangeStreamSubscriptions the constructor} is given, except {@link #subscribe}, {@link #resumeSubscription(String, StartAt)},
 * {@link #start(boolean)}, {@link #stop()} and {@link #shutdown()}, which take it themselves. The first two read the
 * string of a custom checkpoint, which is application code, before they take it. {@link #subscribe} also builds the
 * pipeline before it takes it. Both hand a run to the executor once they have let go of it, since an executor that runs
 * a task on the calling thread when it is full would run the task under it, and the model's own
 * {@code resumeSubscription(String)} takes no monitor for the same reason. {@link #start(boolean)}, {@link #stop()} and
 * {@link #shutdown()} hold it only while they take the ids they act on, and call the model's own
 * {@code resumeSubscription(String)}, {@code pauseSubscription(String)} and {@code cancelSubscription(String)} after
 * they have let go of it, so an override of one runs without it. The threads that read the change streams take it
 * only when a history is lost and when a restart or a resume at the present gets no position, to see whether the run
 * still holds the subscription and to pause one a listener takes over or one held without a position, and wait for no action while
 * they hold it. Nothing waits for an action to return, or for the executor to shut down, while it holds the monitor
 * or a lock of this class, since a virtual thread that waits in a monitor keeps its carrier thread on JDK 21 to 23. So
 * a pause returns the wait for the running action to the model, which runs it once it has let go of its monitor. A
 * pause, a cancel and a shutdown still close the cursor with the monitor held.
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

        /**
         * The model's own {@code resumeSubscription(String)}, so an override of it also runs for a subscription that
         * {@code start(true)} resumes. Called without the model's monitor.
         */
        Subscription resumeSubscription(String subscriptionId);

        /**
         * The model's own {@code pauseSubscription(String)}, so an override of it also runs for a subscription that
         * {@code stop()} pauses. Called without the model's monitor.
         */
        void pauseSubscription(String subscriptionId);

        /**
         * The model's own {@code cancelSubscription(String)}, so an override of it also runs for a subscription that
         * {@code shutdown()} cancels. Called without the model's monitor.
         */
        void cancelSubscription(String subscriptionId);

        /**
         * What a resume throws when the model shut down after the caller's own check and before the resume took the
         * model's monitor. {@code IllegalStateException} unless the model answers a shut down model another way.
         */
        default RuntimeException refusalWhenShutDown(String subscriptionId) {
            return new IllegalStateException(SubscriptionModel.class.getSimpleName() + " is shutdown");
        }
    }

    private final Object monitor;
    private final Model model;
    private final Class<?> modelClass;
    private final Logger log;
    // Each subscription's run and whether it is paused, in one entry, so a pause or a resume changes it in one write.
    // isRunning(..) and isPaused(..) read it without the model's monitor and find the subscription running or paused
    private final ConcurrentMap<String, Held> held = new ConcurrentHashMap<>();
    private final List<HistoryLossListener> historyLossListeners = new CopyOnWriteArrayList<>();
    private final List<QuietPositionListener> quietPositionListeners = new CopyOnWriteArrayList<>();
    private final List<StartRefusalListener> startRefusalListeners = new CopyOnWriteArrayList<>();
    private final TimeRepresentation timeRepresentation;
    private final RetryStrategy retryStrategy;
    private final boolean restartSubscriptionsOnChangeStreamHistoryLost;
    private final @Nullable Integer batchSize;
    private final @Nullable Duration maxAwaitTime;

    private volatile boolean shutdown = false;
    // Whether the model reaches MongoDB through a mongos, unknown until a run first opens at a position of the past
    private volatile @Nullable Boolean throughAMongos;
    private volatile boolean running;
    // Counted under the model's monitor, so a stop() skips the pauses left once a later start(true) has decided, and
    // the other way round
    private volatile int stops;
    private volatile int startsThatResume;
    // The stop() or start(true) running on this thread, so the model's own pauseSubscription(String) and
    // resumeSubscription(String) know the call comes from it, also through an override
    private final ThreadLocal<@Nullable LifecycleCall> lifecycleCall = new ThreadLocal<>();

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
     * @param monitor    The monitor this class takes for a method that changes which subscriptions are known, and that the model's own synchronized methods take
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
     * @param pipeline Builds the pipeline of the change stream, and throws when the model can't apply the filter it
     *                 builds it from. Called after the id is known to be free.
     */
    public Subscription subscribe(String subscriptionId, Supplier<List<Bson>> pipeline, StartAt startAt, Consumer<CloudEvent> action, boolean holdPaused) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(action, "Action cannot be null");
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");

        // Nothing the caller supplies runs while the monitor is held, so neither the filter, the checkpoint's asString()
        // nor the task the executor is handed runs under it. An executor that runs a task on the calling thread when it
        // is full would run that task under it. A duplicate id and a filter the model cannot apply are refused before the checkpoint is
        // read. A position the model can't parse is refused before a shut down model and a catch-up position after it,
        // the order 0.34.0 refused them in, so a shut down model never formats a checkpoint it refuses for another reason.
        synchronized (monitor) {
            if (isKnown(subscriptionId)) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
        }
        // Built here so a filter the model cannot apply is refused to the caller, not on the executor thread
        List<Bson> changeStreamPipeline = pipeline.get();
        ReadPosition position = read(startAt);
        // Asks the caller's executor, so it happens outside the monitor. An executor shut down after this refuses the
        // hand-off below instead
        boolean executorIsShutDown = model.executorIsShutDown();

        @Nullable InternalSubscription registered;
        boolean opens;
        synchronized (monitor) {
            if (isKnown(subscriptionId)) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
            if (position.refusal() != null) {
                throw position.refusal();
            }
            if (shutdown || executorIsShutDown) {
                throw new IllegalStateException(EXECUTOR_IS_SHUT_DOWN);
            }
            opens = running && !holdPaused;
            registered = position.catchup() ? null : register(subscriptionId, changeStreamPipeline, startAt, action, opens);
        }
        if (registered == null) {
            // Formats the checkpoint, so it happens outside the monitor
            MongoCommons.refuseCatchupPosition(startAt);
            throw new IllegalStateException("A catch-up position was not refused");
        }

        InternalSubscription run = registered;
        // A run on a running model opens its change stream. One held paused asks for the present, so this returns
        // without waiting for MongoDB, and a change stream that opens at the answer waits for it
        handToTheExecutor(subscriptionId, run, opens ? () -> runUntilStopped(subscriptionId, run) : run.presentAtSubscribe::ask);
        // Follows every run of the subscription, so it answers true once start() or a resume opens the change stream of
        // one subscribed while the model was stopped, or paused before its change stream opened
        return model.subscription(subscriptionId, run.firstStart.latch, failureOf(subscriptionId, run));
    }

    private static final String EXECUTOR_IS_SHUT_DOWN = "Cannot start subscription because the executor is shutdown or terminated.";

    // What the model makes of a fixed start position, read outside the monitor, which is the refusal of a position it
    // can't parse or whether it is a catch-up position. Read in one go, so a checkpoint whose asString() throws the second
    // time it is read is refused as unparsable rather than thrown past the checks that come before it
    private record ReadPosition(@Nullable RuntimeException refusal, boolean catchup) {
    }

    private ReadPosition read(StartAt startAt) {
        try {
            MongoCommons.checkStartPosition(startAt, subscriptionModelContext());
            return new ReadPosition(null, MongoCommons.isCatchupPosition(startAt));
        } catch (RuntimeException e) {
            return new ReadPosition(e, false);
        }
    }

    // Known from here on rather than once its change stream opens, so a pause or a cancel reaches it while MongoDB
    // cannot be reached, and a wrapper asking which subscriptions the model runs gets the right answer. Opens nothing
    // until start() or a resume does when it is held paused, like a subscription that stop() paused
    private InternalSubscription register(String subscriptionId, List<Bson> changeStreamPipeline, StartAt startAt, Consumer<CloudEvent> action, boolean opens) {
        FirstStart firstStart = new FirstStart();
        StartAt subscribedAt = MongoCommons.refusingCatchupPositionUntilOpened(ownInstanceOf(startAt), subscriptionId, firstStart::hasStarted);
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(subscribedAt);
        PresentAtSubscribe presentAtSubscribe = new PresentAtSubscribe(subscribedAt, log, (present, cancelled) -> recordThePresent(subscriptionId, currentStartAt, present, cancelled));
        InternalSubscription internalSubscription = new InternalSubscription(log, currentStartAt, new AtomicReference<>(), action, changeStreamPipeline, presentAtSubscribe, firstStart, 0);
        held.put(subscriptionId, opens ? Held.running(internalSubscription) : Held.paused(internalSubscription));
        return internalSubscription;
    }

    // After the registration, so refuseStart(..) on the executor thread finds the run it removes, and without the
    // monitor. A pause, a stop, a cancel or a shutdown before the executor runs the task closes the run, as it closes a
    // run the executor has queued, and a subscribe with the same id is refused as a duplicate. A rejection, or a failure
    // the task throws when the executor runs it on this thread, cancels the run this call registered while it still
    // holds the id. A run a resume started meanwhile is left running, and asks for the present itself when it needs it.
    // A rejection after a shutdown throws what the shutdown check throws
    private void handToTheExecutor(String subscriptionId, InternalSubscription registered, Runnable task) {
        try {
            execute(task);
        } catch (RuntimeException e) {
            boolean executorIsShutDown = model.executorIsShutDown();
            synchronized (monitor) {
                Held current = held.get(subscriptionId);
                if (current != null && current.run() == registered && held.remove(subscriptionId, current)) {
                    registered.cancel();
                    registered.firstStart.cancelled(subscriptionId);
                }
                if (shutdown || executorIsShutDown) {
                    throw new IllegalStateException(EXECUTOR_IS_SHUT_DOWN, e);
                }
            }
            throw e;
        }
    }

    // Throws a RejectedExecutionException for a task the executor dropped without throwing, as a ThreadPoolExecutor
    // with CallerRunsPolicy drops one once it is shut down. Whichever of this check and the task comes first decides,
    // so a task this refuses never runs later
    private void execute(Runnable task) {
        AtomicBoolean decided = new AtomicBoolean();
        model.execute(() -> {
            if (decided.compareAndSet(false, true)) {
                task.run();
            }
        });
        if ((shutdown || model.executorIsShutDown()) && decided.compareAndSet(false, true)) {
            throw new RejectedExecutionException("The executor dropped the task, since it or the subscription model is shut down");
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

    /**
     * Throws when the model can't open a change stream at {@code startAt}.
     */
    public void checkStartPosition(StartAt startAt) {
        MongoCommons.checkStartPosition(startAt, subscriptionModelContext());
    }

    // Records the present for a subscription started at the present, so the events written from then on are delivered
    // to it whatever pause, stop, resume or start comes before its change stream opens. A position that isn't the
    // present is left as it is. Retried like opening a change stream, and a pause doesn't end it, so an outage that
    // ends while the subscription is paused loses nothing. A cancel or a shutdown stops it before the next attempt
    // rather than interrupting it, since the thread it runs on belongs to the executor and runs other subscriptions.
    private void recordThePresent(String subscriptionId, AtomicReference<StartAt> currentStartAt, PresentAtSubscribe present, BooleanSupplier cancelled) {
        try {
            Predicate<Throwable> retried = RETRYABLE.and(__ -> !cancelled.getAsBoolean() && !Thread.currentThread().isInterrupted());
            Supplier<@Nullable Void> pin = () -> {
                pinThePresentUnlessNoPosition(currentStartAt, present);
                return null;
            };
            executeWithRetry(testedBeforeEachRetry(pin, retried), retried, retryStrategy).get();
        } catch (RuntimeException e) {
            if (cancelled.getAsBoolean() || shutdown || e instanceof MongoInterruptedException || Thread.currentThread().isInterrupted()) {
                log.debug("Stopped asking MongoDB where the present is for subscription {} because it was cancelled or the model shut down.", subscriptionId, e);
            } else {
                log.warn("Gave up asking MongoDB where the present is for subscription {}, as its retry strategy says. This can keep its change stream from opening, and pausing and resuming the subscription after that starts it again.", subscriptionId, e);
            }
            throw e;
        } catch (Error e) {
            log.error("Asking MongoDB where the present is for subscription {} failed with an error, so its change stream doesn't open.", subscriptionId, e);
            throw e;
        }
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

    // Restarts with the retry strategy's backoff until the subscription is closed or the strategy gives up. A pause,
    // cancel or shutdown closes it, and a resume runs a new one, so a restart due after the backoff opens nothing for
    // a subscription that was paused or cancelled meanwhile, and its last error is logged rather than thrown. When the
    // strategy gives up, the last error is thrown on the executor thread and the subscription stays known and
    // running, so a pause and a resume start it again.
    private void runUntilStopped(String subscriptionId, InternalSubscription internalSubscription) {
        try {
            // Even when the run is already closed, so a pause doesn't end the question. Outside the retry below, so a
            // question the strategy gave up on is thrown like an open it gave up on rather than asked again. A position
            // that is fixed and isn't the present needs no answer, such as one a resume was given, so the run doesn't
            // wait for the question or throw its give-up. A dynamic one is only known once resolved, so it waits.
            if (!needsThePresent(internalSubscription.currentStartAt.get())) {
                internalSubscription.presentAtSubscribe.passedBy();
            } else if (!awaitedThePresent(subscriptionId, internalSubscription)) {
                return;
            }
            executeWithRetry(() -> newInternalSubscription(subscriptionId, internalSubscription), RETRYABLE.and(__ -> !internalSubscription.isIntentionallyClosed()), retryStrategy).run();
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
    // refused here. A dynamic position goes on without the present, since it can resolve to a checkpoint, and is
    // refused as its change stream opens if it resolves to the present then. A fixed position a resume gave, or a
    // restart from the present after a loss of history, goes on and reads the present for itself as its change stream
    // opens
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
    // there just as well as while iterating.
    private void newInternalSubscription(String subscriptionId, InternalSubscription internalSubscription) {
        if (internalSubscription.isIntentionallyClosed()) {
            return;
        }
        // Taken before anything here can throw, so only the first attempt to open the change stream counts the answer
        // as fresh
        boolean answerCameForThisOpen = internalSubscription.tookTheAnswerItWaitedFor();
        AtomicReference<StartAt> currentStartAt = internalSubscription.currentStartAt;
        Consumer<CloudEvent> action = internalSubscription.action;
        MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = null;
        OpenedAt openedAt = null;
        try {
            ChangeStreamIterable<Document> changeStreamDocuments = configured(model.watch(internalSubscription.pipeline));
            SubscriptionModelContext subscriptionModelContext = subscriptionModelContext();
            AtomicReference<@Nullable Checkpoint> presentToOpenAt = new AtomicReference<>();
            StartAt openingPosition = MongoCommons.resolveOpeningPosition(currentStartAt, subscriptionModelContext, () -> {
                Checkpoint present = presentToOpenAt(internalSubscription);
                presentToOpenAt.set(present);
                return present;
            });
            openedAt = new OpenedAt(openingPosition, currentStartAt.get());
            boolean startsOnceTheFirstReplyCame = startsOnceTheFirstReplyCame(subscriptionId, internalSubscription, openingPosition, presentToOpenAt.get(), answerCameForThisOpen);
            ChangeStreamIterable<Document> changeStreamDocumentsAtPosition = MongoCommons.applyStartPosition(changeStreamDocuments, ChangeStreamIterable::startAfter, ChangeStreamIterable::startAtOperationTime, openingPosition, subscriptionModelContext);
            cursor = changeStreamDocumentsAtPosition.cursor();
            if (!internalSubscription.opened(cursor, openedAt)) {
                // Closed while the change stream was opening, and the finally block closes the cursor
                return;
            }

            if (!startsOnceTheFirstReplyCame) {
                internalSubscription.started();
            }
            // After started(), so a resume called from inside the previous run's action, or a start(true) that waits
            // for the run to start, doesn't wait for that action. A run that starts once the first reply came is
            // counted as started by the wait when it finds that action still running
            if (!waitedForThePreviousRuns(subscriptionId, internalSubscription)) {
                return;
            }

            while (!internalSubscription.isIntentionallyClosed()) {
                // Asked before the read, so a listener decides what it may write before it knows what the read returns
                List<Consumer<Checkpoint>> quietPositionConsumers = quietPositionConsumersFor(subscriptionId);
                // Waits on the server for at most maxAwaitTime, and returns null when that batch has no document
                ChangeStreamDocument<Document> changeStreamDocument = cursor.tryNext();
                if (startsOnceTheFirstReplyCame) {
                    internalSubscription.started();
                    startsOnceTheFirstReplyCame = false;
                }
                // A document already fetched when the subscription was closed is left to a resume, rather than
                // delivered to a subscription that is paused or cancelled
                if (!internalSubscription.startDelivering()) {
                    return;
                }
                try {
                    if (changeStreamDocument == null) {
                        reachedQuietPosition(internalSubscription, cursor.getResumeToken(), quietPositionConsumers);
                        continue;
                    }
                    MongoCloudEventsToJsonDeserializer.deserializeToCloudEvent(changeStreamDocument, timeRepresentation)
                            .map(cloudEvent -> new CheckpointAwareCloudEvent(cloudEvent, new MongoResumeTokenCheckpoint(changeStreamDocument.getResumeToken())))
                            .ifPresent(executeWithRetry(attemptWhileOpen(internalSubscription, action), RETRYABLE.and(__ -> !internalSubscription.isIntentionallyClosed()), retryStrategy));
                    // A run a pause closed while the action ran still moves the position, so a plain resume goes on
                    // after the event. Not once a resume has replaced it, since that resume set the position to open at
                    internalSubscription.movedUnlessReplacedTo(StartAt.checkpoint(new MongoResumeTokenCheckpoint(changeStreamDocument.getResumeToken())));
                } finally {
                    internalSubscription.stoppedDelivering();
                }
            }
        } catch (RuntimeException e) {
            // Only the position the stream opened at, so a token read since is reopened as it is
            StartAt heldAtFailure = currentStartAt.get();
            BsonDocument refusedResumeToken = MongoCommons.isChangeStreamResumeTokenNotFound(e) ? MongoCommons.resumeTokenItOpenedAt(heldAtFailure, openedAt) : null;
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
            } else if (cursor == null && e instanceof UnsupportedStartAtException unsupportedStartAt && MongoCommons.isCatchupPosition(unsupportedStartAt.startAt())) {
                // Only a catch-up's position before the cursor exists, since an action can throw this type too, as can
                // the function with another position, and those restart like any other failure
                refuseStart(subscriptionId, internalSubscription, unsupportedStartAt);
            } else if (isChangeStreamHistoryLost(e)) {
                // A loss reported as the change stream opens comes before the wait above, and a listener that takes
                // the subscription over can call the action, as a catch-up replay does
                if (!waitedForThePreviousRuns(subscriptionId, internalSubscription)) {
                    return;
                }
                if (takenOverAfterHistoryLoss(subscriptionId, internalSubscription, openedAt, e)) {
                    return;
                }
                if (restartSubscriptionsOnChangeStreamHistoryLost) {
                    StartAt restartPosition = restartPositionAfterHistoryLost(subscriptionId, internalSubscription, e);
                    if (restartPosition != null) {
                        internalSubscription.movedUnlessReplacedTo(restartPosition);
                    }
                    throw e;
                } else {
                    refuseStart(subscriptionId, internalSubscription, historyLostRefusalOf(subscriptionId, internalSubscription.currentStartAt.get(), openedAt, internalSubscription.fellBack.get(), e));
                }
            } else if (shutdown) {
                log.debug("Subscription {} is shutting down, ignoring {}.", subscriptionId, e.getClass().getName(), e);
            } else if (refusedResumeToken != null) {
                // The same token is refused on every attempt, so the retry reopens at the time inside it. A token
                // with no readable time refuses the start
                BsonTimestamp fallBackTo = MongoCommons.clusterTimeOf(refusedResumeToken);
                if (fallBackTo == null) {
                    UnsupportedStartAtException refusal = new UnsupportedStartAtException(StartAt.checkpoint(new MongoResumeTokenCheckpoint(refusedResumeToken)),
                            MongoCommons.unreadableResumeTokenRefusedMessage(subscriptionId, refusedResumeToken));
                    refusal.initCause(e);
                    refuseStart(subscriptionId, internalSubscription, refusal);
                } else {
                    log.warn(MongoCommons.resumeTokenRefusedFallbackMessage(subscriptionId, refusedResumeToken, fallBackTo), e);
                    internalSubscription.fellBackUnlessReplaced(MongoCommons.fellBack(heldAtFailure, requireNonNull(openedAt), StartAt.checkpoint(new MongoOperationTimeCheckpoint(fallBackTo))));
                    throw e;
                }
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
    }

    // What a handle of the subscription throws, whichever run it was returned for. A refusal of any run reaches every
    // handle, and a hold reaches the handles returned for the held run and the runs before it, so a resume handle
    // whose run hasn't opened yet doesn't throw the hold that run ends. A run that starts after a hold clears it for
    // all of them. On finding a failure it passes through the map's update for the id first, since refuseStart(..)
    // records the refusal inside that update and the run is gone only once it ends, so a subscribe right after the
    // throw finds the id free
    private Supplier<@Nullable RuntimeException> failureOf(String subscriptionId, InternalSubscription returnedFor) {
        FirstStart firstStart = returnedFor.firstStart;
        int number = returnedFor.number;
        return () -> {
            RuntimeException notHandedOver = returnedFor.notHandedOver();
            if (notHandedOver != null) {
                return notHandedOver;
            }
            RuntimeException failure = firstStart.failure(number);
            if (failure != null) {
                held.computeIfPresent(subscriptionId, (__, current) -> current);
            }
            return failure;
        };
    }

    // Refused rather than retried, since a retry runs without end by default and the start never ends. Whoever takes
    // the run out of the map first decides. A pause or a cancel that got there first owns what happens next, and a
    // resume asks the start again. Recorded inside the map's atomic update, so whoever reads the run as gone finds the
    // failure, and without the model's monitor, since whoever holds it may be waiting for this handle. A handle that
    // finds the failure waits for that update to end before it throws, as failureOf(..) says, so the id is free by
    // then also for a run that had started, whose waiters were released already. The start refusal listeners are told
    // last, and only when this run was still in the map. Logged at debug level before the update, and at error level
    // only once it refused this run
    private void refuseStart(String subscriptionId, InternalSubscription internalSubscription, UnsupportedStartAtException refusal) {
        log.debug("Cannot open the change stream of subscription {} at its start position.", subscriptionId, refusal);
        AtomicBoolean refused = new AtomicBoolean();
        held.computeIfPresent(subscriptionId, (__, current) -> {
            if (current.paused() || current.run() != internalSubscription) {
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

    // The start refusal listeners are told it is held, not refused, since a refusal tells them the id is free and this
    // run keeps it. The history loss listeners were asked about a loss before the restart, and there is no position to
    // tell them it restarts from. The handle a resume returned for this run throws the refusal from its next wait on,
    // also when an earlier wait counted this run as started, and so does the handle subscribe returned, until a later
    // run starts. The refusal is recorded before the run is changed to paused, as refuseStart records it before it
    // removes the run, so a start(true) that finds the run no longer running reads the refusal
    private void heldPausedWithoutAPosition(String subscriptionId, InternalSubscription internalSubscription, NoPositionAtThePresent noPosition) {
        UnsupportedStartAtException refusal = noPosition.heldRefusalOf(subscriptionId, internalSubscription.currentStartAt.get());
        if (pausedOnThisRun(subscriptionId, internalSubscription, () -> internalSubscription.recordHeld(refusal))) {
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
        Checkpoint lostFrom = MongoCommons.lostFrom(internalSubscription.currentStartAt.get(), openedAt, internalSubscription.fellBack.get());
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
    // refuseStart(..). Changes it to paused before it closes the cursor, as a pause does, and waits for no action while
    // the monitor is held
    private boolean pausedOnThisRun(String subscriptionId, InternalSubscription internalSubscription) {
        return pausedOnThisRun(subscriptionId, internalSubscription, () -> {
        });
    }

    // beforeItLeaves runs only when the run is paused, while it is still in the map
    private boolean pausedOnThisRun(String subscriptionId, InternalSubscription internalSubscription, Runnable beforeItLeaves) {
        synchronized (monitor) {
            if (shutdown || runningRun(subscriptionId) != internalSubscription) {
                return false;
            }
            beforeItLeaves.run();
            // The executor thread only removes a running run, so under the monitor this is still the run's entry
            pauseRunning(subscriptionId, internalSubscription);
            internalSubscription.close();
            return true;
        }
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
                log.warn("There was not enough oplog to resume subscription {}, will restart subscription from current time. The reply to {} had no {}, so the restart asks for it again when it opens the change stream. Reply was: {}",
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
        log.warn("There was not enough oplog to resume subscription {}, will restart subscription from current time, operation time {}.", subscriptionId, operationTime, historyLost);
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
        requireNonNull(listener, StartRefusalListener.class.getSimpleName() + " cannot be null");
        startRefusalListeners.add(listener);
    }

    public void removeStartRefusalListener(StartRefusalListener listener) {
        requireNonNull(listener, StartRefusalListener.class.getSimpleName() + " cannot be null");
        startRefusalListeners.remove(listener);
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
        for (StartRefusalListener listener : startRefusalListeners) {
            try {
                listener.handleStartRefusal(subscriptionId, copyOf(refusal));
            } catch (RuntimeException e) {
                log.error("A listener failed when told that the start position of subscription {} was refused. The subscription stays refused, and the other listeners are told.", subscriptionId, e);
            }
        }
    }

    // Each listener gets a copy, as in startRefused, with the refusal the run holds as its cause, which
    // isHeldPausedFor(..) knows it by
    private void heldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
        for (StartRefusalListener listener : startRefusalListeners) {
            try {
                listener.handleHeldPaused(subscriptionId, copyOf(refusal));
            } catch (RuntimeException e) {
                log.error("A listener failed when told that subscription {} is held paused without a position at the present. The subscription stays paused, and the other listeners are told.", subscriptionId, e);
            }
        }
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
    private static UnsupportedStartAtException historyLostRefusalOf(String subscriptionId, StartAt currentStartAt, @Nullable OpenedAt openedAt, @Nullable FellBack fellBack, RuntimeException historyLost) {
        Checkpoint lostFrom = MongoCommons.lostFrom(currentStartAt, openedAt, fellBack);
        UnsupportedStartAtException refusal = new UnsupportedStartAtException(lostFrom == null ? currentStartAt : StartAt.checkpoint(lostFrom),
                "There was not enough oplog to resume subscription \"" + subscriptionId + "\"" + (lostFrom == null ? "" : " from " + lostFrom.asString())
                        + ", and restartSubscriptionsOnChangeStreamHistoryLost is off, so it is not restarted. Use a catch-up subscription to get up to speed, "
                        + "remove its checkpoint from the durable storage when one stores it, or turn restartSubscriptionsOnChangeStreamHistoryLost on. "
                        + SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT);
        refusal.initCause(historyLost);
        return refusal;
    }

    // The position the run's change stream opens at when its position resolves to the present. Refused for a dynamic
    // position the subscription was made with whose read at the subscribe gave none, as a start at the present is, since
    // a later present skips what was written since the subscribe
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

    public void cancelSubscription(String subscriptionId) {
        Held removed = held.remove(subscriptionId);
        if (removed != null) {
            removed.run().cancel();
            removed.run().firstStart.cancelled(subscriptionId);
        }
    }

    /**
     * Marks the model shut down under the model's monitor, so a later start, stop, subscribe or resume is refused, also
     * one an override of {@code cancelSubscription} makes. It then cancels each running subscription through the
     * model's own {@code cancelSubscription(String)} without the monitor, cancels what is left with it, and shuts the
     * executor down. A cancel that throws doesn't stop the others, and the first failure is thrown at the end.
     */
    public void shutdown() {
        List<String> runningIds;
        synchronized (monitor) {
            shutdown = true;
            running = false;
            runningIds = idsThatAre(false);
        }
        List<RuntimeException> failures = new ArrayList<>();
        try {
            for (String subscriptionId : runningIds) {
                try {
                    model.cancelSubscription(subscriptionId);
                } catch (RuntimeException e) {
                    failures.add(e);
                }
            }
        } finally {
            synchronized (monitor) {
                // The paused subscriptions too, so a question for the present still waiting for an executor thread
                // isn't asked while the executor shuts down, and any running one an override of cancelSubscription left
                held.forEach((subscriptionId, current) -> {
                    current.run().cancel();
                    current.run().firstStart.cancelled(subscriptionId);
                });
                held.clear();
            }
            model.shutdownExecutor();
        }
        throwTheFirstOf(failures);
    }

    private static void throwTheFirstOf(List<RuntimeException> failures) {
        if (!failures.isEmpty()) {
            RuntimeException first = failures.getFirst();
            failures.subList(1, failures.size()).forEach(first::addSuppressed);
            throw first;
        }
    }

    /**
     * Takes the ids of the running subscriptions under the model's monitor, then pauses each through the model's own
     * {@code pauseSubscription(String)} without the monitor, so an override of it runs without the monitor too. Once a
     * later {@code start(true)} has taken its ids, the pauses left are skipped, so the subscriptions end up as if this
     * stop had run first. Waits for the running actions together at the end.
     */
    public void stop() {
        List<String> runningIds;
        LifecycleCall call;
        synchronized (monitor) {
            if (shutdown) {
                return;
            }
            running = false;
            stops++;
            call = LifecycleCall.pausing(startsThatResume);
            runningIds = idsThatAre(false);
        }
        // A pause that throws doesn't stop the others. A failure after a shutdown isn't thrown, since the shutdown
        // cancels the subscription
        List<RuntimeException> failures = new ArrayList<>();
        runAs(call, () -> {
            for (String subscriptionId : runningIds) {
                if (shutdown || call.isOvertaken(this)) {
                    break;
                }
                try {
                    call.callFor(subscriptionId, () -> {
                        model.pauseSubscription(subscriptionId);
                        return null;
                    });
                } catch (UnknownSubscriptionException | SubscriptionNotRunningException e) {
                    // The executor thread and a cancel remove a run, and such a run has nothing left to pause
                    if (isKnown(subscriptionId) && !shutdown) {
                        failures.add(e);
                    }
                } catch (RuntimeException e) {
                    if (!shutdown) {
                        failures.add(e);
                    }
                }
            }
        });
        // One second for all of them together rather than one each
        long waitsUntil = System.nanoTime() + WAIT_FOR_A_RUNNING_ACTION.toNanos();
        call.paused.forEach((subscriptionId, internalSubscription) -> waitForTheActionOf(subscriptionId, internalSubscription, waitsUntil));
        throwTheFirstOf(failures);
    }

    /**
     * With {@code resumeSubscriptionsAutomatically}, takes the ids of the paused subscriptions under the model's
     * monitor, then resumes each through the model's own {@code resumeSubscription(String)} without the monitor, so an
     * override of it runs without the monitor too. Once a later {@code stop()} has taken its ids, the resumes left are
     * skipped, so the subscriptions end up as if this start had run first. Waits for the resumed subscriptions to start
     * at the end.
     */
    public void start(boolean resumeSubscriptionsAutomatically) {
        List<String> pausedIds;
        LifecycleCall call;
        synchronized (monitor) {
            if (shutdown) {
                return;
            }
            running = true;
            if (!resumeSubscriptionsAutomatically) {
                return;
            }
            startsThatResume++;
            call = LifecycleCall.resuming(stops);
            pausedIds = idsThatAre(true);
        }
        // A failure after a shutdown isn't thrown, since the shutdown cancels the subscription
        Map<String, ResumedByStart> resumed = new LinkedHashMap<>();
        List<RuntimeException> failures = new ArrayList<>();
        runAs(call, () -> {
            for (String subscriptionId : pausedIds) {
                if (shutdown || call.isOvertaken(this)) {
                    break;
                }
                // An override may already have resumed or cancelled this subscription while resuming an earlier one
                if (pausedRun(subscriptionId) == null) {
                    continue;
                }
                try {
                    Subscription subscription = call.callFor(subscriptionId, () -> model.resumeSubscription(subscriptionId));
                    // The run this start's resume made, also when a pause or a refusal has ended it since. None when
                    // the resume was skipped or an override didn't resume
                    InternalSubscription run = call.resumed.remove(subscriptionId);
                    if (run != null) {
                        resumed.put(subscriptionId, new ResumedByStart(subscription, run));
                    }
                } catch (UnknownSubscriptionException e) {
                    // A cancel or a refusal on the executor thread removed the subscription since start decided
                    if (isKnown(subscriptionId) && !shutdown) {
                        failures.add(e);
                    }
                } catch (RuntimeException e) {
                    if (!shutdown) {
                        failures.add(e);
                    }
                }
            }
        });
        resumed.forEach((subscriptionId, resumedByStart) -> {
            try {
                waitUntilStartedOrNoLongerRunning(subscriptionId, resumedByStart);
            } catch (RuntimeException e) {
                failures.add(e);
            }
        });
        throwTheFirstOf(failures);
    }

    private record ResumedByStart(Subscription subscription, InternalSubscription run) {
    }

    // Puts the outer call back afterwards, so a start or a stop an override makes inside another one doesn't end the
    // outer call
    private void runAs(LifecycleCall call, Runnable calls) {
        @Nullable LifecycleCall outer = lifecycleCall.get();
        lifecycleCall.set(call);
        try {
            calls.run();
        } finally {
            if (outer == null) {
                lifecycleCall.remove();
            } else {
                lifecycleCall.set(outer);
            }
        }
    }

    // The stop, or the start when resumes is true, that asked the model to pause or resume subscriptionId. Only the
    // first such call on this thread is the one it asked for, so a later one counts as a direct call
    private @Nullable LifecycleCall lifecycleCallFor(String subscriptionId, boolean resumes) {
        LifecycleCall call = lifecycleCall.get();
        return call != null && call.resumes == resumes && call.take(subscriptionId) ? call : null;
    }

    // One stop() or start(true). It is overtaken once a call of the other kind takes its ids after it
    private static final class LifecycleCall {
        final boolean resumes;
        private final int otherKindSeen;
        // The id this call asked the model to pause or resume, until the model gets to it
        private @Nullable String asked;
        // Read and written on the thread of the call only
        final Map<String, InternalSubscription> paused = new LinkedHashMap<>();
        final Map<String, InternalSubscription> resumed = new LinkedHashMap<>();

        private LifecycleCall(boolean resumes, int otherKindSeen) {
            this.resumes = resumes;
            this.otherKindSeen = otherKindSeen;
        }

        static LifecycleCall pausing(int startsThatResume) {
            return new LifecycleCall(false, startsThatResume);
        }

        static LifecycleCall resuming(int stops) {
            return new LifecycleCall(true, stops);
        }

        boolean isOvertaken(ChangeStreamSubscriptions subscriptions) {
            return otherKindSeen != (resumes ? subscriptions.stops : subscriptions.startsThatResume);
        }

        <T extends @Nullable Object> T callFor(String subscriptionId, Supplier<T> modelCall) {
            asked = subscriptionId;
            try {
                return modelCall.get();
            } finally {
                asked = null;
            }
        }

        boolean take(String subscriptionId) {
            if (!subscriptionId.equals(asked)) {
                return false;
            }
            asked = null;
            return true;
        }
    }

    private void waitUntilStartedOrNoLongerRunning(String subscriptionId, ResumedByStart resumedByStart) {
        Subscription subscription = resumedByStart.subscription();
        InternalSubscription internalSubscription = resumedByStart.run();
        while (!subscription.waitUntilStarted(Duration.ofMillis(100))) {
            if (shutdown || runningRun(subscriptionId) != internalSubscription || internalSubscription.hasStoppedRestarting()) {
                // Asked once more, since a refused or held run has recorded its failure by then, which the handle
                // throws
                subscription.waitUntilStarted(Duration.ZERO);
                return;
            }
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
     */
    public Subscription resumeSubscription(String subscriptionId, @Nullable StartAt repositionTo) {
        // Reads a custom checkpoint with its asString(), which is caller code, so it runs before the model's monitor is
        // taken and the code under it reads nothing from the checkpoint
        Checkpoint unreadable = repositionTo == null ? null : notAChangeStreamPosition(repositionTo);
        String unreadableAsString = unreadable == null ? null : unreadable.asString();
        Resumed resumed;
        synchronized (monitor) {
            LifecycleCall start = repositionTo == null ? lifecycleCallFor(subscriptionId, true) : null;
            if (start != null && !shutdown) {
                InternalSubscription current = isRunning(subscriptionId) || start.isOvertaken(this) ? runOf(subscriptionId) : null;
                if (current != null) {
                    // Already running, or a later stop() has taken its ids and the subscription stays paused. The
                    // handle follows every run of the subscription, as the one subscribe returned does
                    return model.subscription(subscriptionId, current.firstStart.latch, failureOf(subscriptionId, current));
                }
            }
            resumed = resumeHoldingTheMonitor(subscriptionId, repositionTo, unreadableAsString);
            if (start != null) {
                start.resumed.put(subscriptionId, resumed.run());
            }
        }
        handToTheExecutor(resumed);
        return resumed.subscription();
    }

    private @Nullable InternalSubscription runOf(String subscriptionId) {
        Held current = held.get(subscriptionId);
        return current == null ? null : current.run();
    }

    // A resumed run and the paused run it replaced, which holds the id again when the executor refuses the resumed one
    private record Resumed(String subscriptionId, InternalSubscription run, InternalSubscription paused, Subscription subscription) {
    }

    private Resumed resumeHoldingTheMonitor(String subscriptionId, @Nullable StartAt repositionTo, @Nullable String unreadableAsString) {
        if (shutdown) {
            throw model.refusalWhenShutDown(subscriptionId);
        }
        requireKnown(subscriptionId);
        if (isRunning(subscriptionId)) {
            throw new SubscriptionAlreadyRunningException(subscriptionId);
        }

        InternalSubscription internalSubscription = pausedRun(subscriptionId);
        if (internalSubscription == null) {
            throw new SubscriptionNotRunningException(subscriptionId);
        }
        UnaryOperator<StartAt> reposition = repositioning(subscriptionId, repositionTo, unreadableAsString, internalSubscription.presentAtSubscribe);
        running = true;

        // Shares the same currentStartAt reference so a resume continues from the last change-stream document
        // read before the subscription was paused, not the original StartAt, unless repositionTo replaces it.
        InternalSubscription resumed = internalSubscription.replacedBy(reposition);
        // One write replaces the paused run with the resumed one, so the subscription is paused or running at every moment
        held.put(subscriptionId, Held.running(resumed));
        return new Resumed(subscriptionId, resumed, internalSubscription, model.subscription(subscriptionId, resumed.startedLatch, failureOf(subscriptionId, resumed)));
    }

    // On the resuming thread, without the monitor unless an override of resumeSubscription(String) took it itself. A
    // failed hand-off gives the id back to the paused run only while the resumed run still holds it, so a later resume
    // of the same id keeps its run
    private void handToTheExecutor(Resumed resumed) {
        String subscriptionId = resumed.subscriptionId();
        try {
            execute(() -> runUntilStopped(subscriptionId, resumed.run()));
        } catch (RejectedExecutionException e) {
            if (shutdown) {
                throw model.refusalWhenShutDown(subscriptionId);
            }
            if (model.executorIsShutDown()) {
                pausedAgain(resumed, e);
                throw e;
            }
            log.warn("The executor has no thread for resumed subscription {}, so it is handed to the executor again until it takes it. The subscription counts as running meanwhile.", subscriptionId, e);
            Thread.ofVirtual().name("occurrent-resume-" + subscriptionId).start(() -> handToTheExecutorAgain(subscriptionId, resumed.run()));
        } catch (RuntimeException e) {
            pausedAgain(resumed, e);
            throw e;
        }
    }

    // Replaces the position the subscription has read to with repositionTo, or keeps it when repositionTo is a
    // checkpoint the change stream can't open at. A dynamic repositionTo is resolved when the change stream opens, as
    // any dynamic position is, and the position it replaced stands in for it whenever it resolves to such a checkpoint,
    // with the present asked for at subscribe when that is the position the subscription was made with.
    private @Nullable UnaryOperator<StartAt> repositioning(String subscriptionId, @Nullable StartAt repositionTo, @Nullable String unreadableAsString, PresentAtSubscribe present) {
        if (repositionTo == null) {
            return null;
        }
        if (unreadableAsString != null) {
            logResumingFromTheTrackedPosition(subscriptionId, unreadableAsString);
            return null;
        }
        if (!repositionTo.isDynamic()) {
            return __ -> repositionTo;
        }
        return tracked -> StartAt.dynamic(ctx -> {
            StartAt resolved = repositionTo.get(ctx);
            if (notAChangeStreamPosition(resolved) instanceof Checkpoint unreadable) {
                logResumingFromTheTrackedPosition(subscriptionId, unreadable.asString());
                StartAt fallback = present.pinnedIfSubscribedAt(tracked);
                NoPositionAtThePresent noPosition = present.noPositionAt(tracked);
                if (noPosition == null) {
                    return fallback;
                }
                // Resolved here, since the run's own position isn't the one the subscription was made with, so opening
                // at the present would read a later present rather than be refused as that position is
                StartAt resolvedFallback = fallback.get(ctx);
                if (MongoCommons.opensAtThePresent(resolvedFallback)) {
                    throw noPosition;
                }
                return resolvedFallback;
            }
            return resolved;
        });
    }

    // The checkpoint in position when the change stream can't open at it and would open at the present instead
    private static @Nullable Checkpoint notAChangeStreamPosition(@Nullable StartAt position) {
        return position instanceof StartAtCheckpoint checkpoint && MongoCommons.opensAtThePresent(position) ? checkpoint.checkpoint : null;
    }

    private void logResumingFromTheTrackedPosition(String subscriptionId, String unreadable) {
        log.info("Subscription {} resumes from its own position rather than at checkpoint {}, which is not a change stream position. Events that checkpoint already covers can be delivered again.",
                subscriptionId, unreadable);
    }

    // Replaces the resumed run in one write, and only while it still holds the id running. The handle of the resumed
    // run then throws the failure
    private void pausedAgain(Resumed resumed, RuntimeException failure) {
        synchronized (monitor) {
            held.replace(resumed.subscriptionId(), Held.running(resumed.run()), Held.paused(resumed.paused()));
        }
        resumed.run().notHandedOver(failure);
    }

    // With a backoff, until the executor takes the run, a pause or a cancel closes it, or the model or the executor
    // shuts down. A resume can come from a lease handover or from start(true), which nothing repeats, so a rejection
    // thrown to its caller would leave the subscription paused for good. A run the executor never took stops
    // start(true) from waiting for it
    private void handToTheExecutorAgain(String subscriptionId, InternalSubscription resumed) {
        AtomicBoolean taken = new AtomicBoolean();
        try {
            HAND_TO_THE_EXECUTOR_AGAIN.onError((info, e) -> {
                if (info.getAttemptNumber() % REJECTIONS_BETWEEN_WARNINGS == 0) {
                    log.warn("The executor still has no thread for resumed subscription {} after {} tries, so it is handed to the executor again.", subscriptionId, info.getAttemptNumber(), e);
                }
            }).execute(() -> {
                if (!resumed.isIntentionallyClosed() && !shutdown) {
                    execute(() -> runUntilStopped(subscriptionId, resumed));
                    taken.set(true);
                }
            }, e -> e instanceof RejectedExecutionException && !resumed.isIntentionallyClosed() && !shutdown && !model.executorIsShutDown());
        } catch (RuntimeException e) {
            log.debug("Stopped handing resumed subscription {} to the executor, since it was paused or cancelled, or the model or the executor shut down.", subscriptionId, e);
        } finally {
            if (!taken.get()) {
                resumed.stoppedRestarting();
            }
        }
    }

    /**
     * Pauses a subscription, and returns the wait for its action when that is running. The model runs the wait once it
     * has let go of its monitor, so a call for another subscription doesn't wait for the paused one's action. The wait
     * returns once the action has, or after a second, and at once when called from inside the action. While
     * {@link #stop()} pauses, the wait returns at once and stop() waits for all the actions together. A resume waits for
     * the action with no deadline, on the resumed run's own thread, before that run delivers anything.
     */
    public Runnable pauseSubscription(String subscriptionId) {
        if (shutdown) {
            throw new IllegalStateException(SubscriptionModel.class.getSimpleName() + " is shutdown");
        }
        requireKnown(subscriptionId);
        LifecycleCall stop = lifecycleCallFor(subscriptionId, false);
        if (stop != null && (isPaused(subscriptionId) || stop.isOvertaken(this))) {
            // Already paused, or a later start(true) has taken its ids and the subscription stays running
            return () -> {
            };
        }
        if (isPaused(subscriptionId)) {
            throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
        } else if (!isRunning(subscriptionId)) {
            throw new SubscriptionNotRunningException(subscriptionId);
        }

        // Changed to paused in one write before the cursor closes, so the subscription is running or paused at every
        // moment, whatever closing it ends in
        AtomicReference<@Nullable InternalSubscription> toClose = new AtomicReference<>();
        held.computeIfPresent(subscriptionId, (__, current) -> {
            if (current.paused()) {
                return current;
            }
            toClose.set(current.run());
            return Held.paused(current.run());
        });
        InternalSubscription internalSubscription = toClose.get();
        if (internalSubscription == null) {
            return () -> {
            };
        }
        internalSubscription.close();
        if (stop != null) {
            stop.paused.put(subscriptionId, internalSubscription);
            return () -> {
            };
        }
        return () -> waitForTheActionOf(subscriptionId, internalSubscription, System.nanoTime() + WAIT_FOR_A_RUNNING_ACTION.toNanos());
    }

    private void waitForTheActionOf(String subscriptionId, InternalSubscription internalSubscription, long waitsUntil) {
        if (!internalSubscription.waitUntilNotDelivering(waitsUntil)) {
            log.debug("The action of subscription {} was still running when the pause stopped waiting for it.", subscriptionId);
        }
    }

    // The question to MongoDB for the position that fixes where a subscription started at the present opens.
    // One question shared by every run of the subscription, asked again after the retry strategy gives up on it. MongoDB
    // giving no position is an answer, not a give-up, and isn't asked again, since a later answer would skip what was
    // written since the subscribe. It's asked on the executor right after subscribe(..) on a stopped model, or by the
    // first run that gets to it. A pause doesn't stop it.
    private static final class PresentAtSubscribe {
        private final StartAt subscribedAt;
        private final BiConsumer<PresentAtSubscribe, BooleanSupplier> question;
        private volatile @Nullable Checkpoint answer;
        private volatile FutureTask<Void> asking;
        private volatile boolean cancelled;
        // Set by the first run to get here, whether it waits for the answer or not
        private volatile boolean reached;
        // Set when the read gave no position, and kept, so the question isn't asked again
        private volatile @Nullable NoPositionAtThePresent noPosition;
        // Closed by a cancel, and not by a pause, which the question outlives
        final ReadOfThePresent readOfThePresent;

        PresentAtSubscribe(StartAt subscribedAt, Logger log, BiConsumer<PresentAtSubscribe, BooleanSupplier> question) {
            this.subscribedAt = subscribedAt;
            this.question = question;
            this.readOfThePresent = new ReadOfThePresent(log);
            this.asking = newQuestion();
        }

        void ask() {
            asking.run();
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
        // executors don't clear the interrupt between tasks
        void cancel() {
            synchronized (this) {
                cancelled = true;
                asking.cancel(false);
            }
            readOfThePresent.close();
        }

        // Asks here when nobody has yet, and otherwise waits for the answer, so the change stream never opens later
        // than the position it records. A run closed meanwhile stops waiting and frees its thread, and the question goes
        // on without it. False when the run was closed or the question cancelled first. When the retry strategy gives
        // up, or MongoDB gives no position, its error is thrown to the open run waiting for the answer, or to the first
        // run of all when the give-up came before it, as when the strategy gives up opening the change stream. Any
        // later run that finds the question given up asks again. Every run that gets the answer after MongoDB gave no
        // position has that answer thrown.
        boolean awaitedBy(InternalSubscription run) {
            boolean anEarlierRunReached = reached;
            reached = true;
            FutureTask<Void> current = asking;
            if (anEarlierRunReached && current.state() == Future.State.FAILED) {
                askAgainAfter(current);
                current = asking;
            }
            boolean answeredBeforeThisRun = current.isDone();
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
                    askAgainAfter(current);
                    Throwable gaveUpOn = e.getCause();
                    if (gaveUpOn instanceof RuntimeException runtimeException) {
                        throw runtimeException;
                    } else if (gaveUpOn instanceof Error error) {
                        throw error;
                    }
                    throw new IllegalStateException(gaveUpOn);
                }
            }
        }

        // For a run whose position needs no answer, so a give-up it never saw is asked again by a later run rather
        // than thrown to it
        void passedBy() {
            reached = true;
        }

        private synchronized void askAgainAfter(FutureTask<Void> failed) {
            if (!cancelled && asking == failed) {
                asking = newQuestion();
            }
        }

        private FutureTask<Void> newQuestion() {
            return new FutureTask<>(() -> question.accept(this, () -> cancelled), null);
        }
    }

    private enum Waited {RETURNED, STILL_DELIVERING, CLOSED}

    // The cursor of a read of the present while it is open, so a pause, a cancel or a shutdown that closes the owner of
    // the read closes the cursor too. A read that opens after the close is refused. One read at a time per owner, since
    // a run reads on its own thread and the question at the subscribe asks once at a time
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

        // Closes the cursor outside the lock, since closing it waits for the server
        void close() {
            MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor;
            synchronized (this) {
                closed = true;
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
    private static final class NoPositionAtThePresent extends RuntimeException {
        NoPositionAtThePresent(String what) {
            super(what);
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

    // A new exception for every handle that throws the refusal, with the refusal as its cause. start(true) adds the
    // failures after the first to it as suppressed, and those would otherwise show up in what every other handle throws
    private static UnsupportedStartAtException copyOf(UnsupportedStartAtException refusal) {
        UnsupportedStartAtException copy = new UnsupportedStartAtException(refusal.startAt(), requireNonNull(refusal.getMessage()));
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
        // The started latch of each run a resume made, until that run or a later one starts or fails. A run paused
        // before it started never releases its own latch, so the handle the resume returned for it waits for a later
        // run, as the handle subscribe returned does
        private final NavigableMap<Integer, CountDownLatch> runsNotYetAnswered = new TreeMap<>();
        // The number of the last run made, 0 for the one subscribe made. A number is never given out twice, also after
        // a refused resume gives the id back to the run it replaced
        private int lastRun;

        synchronized int nextRun() {
            return ++lastRun;
        }

        synchronized void resumed(int run, CountDownLatch startedLatch) {
            runsNotYetAnswered.put(run, startedLatch);
        }

        // A run the executor never took answers with its own failure, not with a later run
        synchronized void notHandedOver(int run) {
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

        void recordHeld(UnsupportedStartAtException refusal, int run) {
            hold = new Hold(refusal, run);
        }

        // A cancel or a shutdown ends a hold, since no resume can start the subscription any more. One that had
        // started answers true again, as after a stop. One that never started goes on throwing, since its waiters were
        // given the hold already, now with what a caller can still do
        synchronized void cancelled(String subscriptionId) {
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

        @Nullable RuntimeException failure(int run) {
            UnsupportedStartAtException refused = refusal.get();
            if (refused != null) {
                return copyOf(refused);
            }
            Hold heldFor = hold;
            return heldFor == null || heldFor.run < run ? null : copyOf(heldFor.refusal);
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
        // Set when this run is held paused, and never cleared, since a resume replaces the run
        private volatile @Nullable UnsupportedStartAtException heldFor;
        // Shared by every run of the subscription
        final FirstStart firstStart;
        // 0 for the run a subscribe made, and one more than the last run of the subscription for a run a resume made
        final int number;
        // Set when the executor didn't take this run, before startedLatch is released
        private volatile @Nullable RuntimeException notHandedOver;
        private final CountDownLatch stoppedRestartingLatch = new CountDownLatch(1);
        final AtomicReference<StartAt> currentStartAt;
        // Shared by every run of the subscription, so a resume keeps it. Where a resume token MongoDB refused moved the
        // subscription to, so a loss of history before the next document names the checkpoint it opened at. Dropped
        // once a document or a quiet position moves the position, or a restart does, and by an opening at another
        // position
        final AtomicReference<@Nullable FellBack> fellBack;
        // Shared by every run of the subscription
        final PresentAtSubscribe presentAtSubscribe;
        final Consumer<CloudEvent> action;
        private volatile boolean intentionallyClosed = false;
        // Not a monitor, since a pause waits on it for the action to return
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition stoppedDelivering = lock.newCondition();
        // Set under lock once a resume has created the next run of the subscription
        private boolean replaced;
        // Set under lock by a cancel or a shutdown
        private boolean cancelled;
        // Read and written under lock. The cursor the current attempt delivers from, and the thread running the action
        // or handing over a quiet position right now.
        private @Nullable MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor;
        private @Nullable Thread delivering;
        // The run a resume replaced to create this run, until this run has waited for it and every run before it to
        // stop delivering
        private volatile @Nullable InternalSubscription previous;
        // The read this run makes of the present for itself, as a resume or a restart from the present does
        final ReadOfThePresent readOfThePresent;
        // Set when the answer to the subscribe's question for the present came while this run waited for it, and
        // taken by the run's first open, so a retry that opens later doesn't count that answer as still in the oplog
        private final AtomicBoolean answerItWaitedFor = new AtomicBoolean();

        private InternalSubscription(Logger log, AtomicReference<StartAt> currentStartAt, AtomicReference<@Nullable FellBack> fellBack, Consumer<CloudEvent> action, List<Bson> pipeline,
                                     PresentAtSubscribe presentAtSubscribe, FirstStart firstStart, int number) {
            this.number = number;
            this.log = log;
            this.readOfThePresent = new ReadOfThePresent(log);
            this.pipeline = pipeline;
            this.currentStartAt = currentStartAt;
            this.fellBack = fellBack;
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

        // Under the same lock as movedUnlessReplacedTo, so an action of this run that returns after the pause waited
        // for it cannot move the position once the run that replaces it exists
        InternalSubscription replacedBy(@Nullable UnaryOperator<StartAt> reposition) {
            lock.lock();
            try {
                replaced = true;
                if (reposition != null) {
                    // In one step, since the operation time asked for at subscribe can be recorded meanwhile
                    currentStartAt.updateAndGet(reposition);
                }
                InternalSubscription next = new InternalSubscription(log, currentStartAt, fellBack, action, pipeline, presentAtSubscribe, firstStart, firstStart.nextRun());
                next.previous = this;
                firstStart.resumed(next.number, next.startedLatch);
                return next;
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

        // The waiter's flag is read under this run's lock, and close() of the waiter signals under it after setting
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
                FellBack fellBackTo = fellBack.get();
                if (fellBackTo != null && !MongoCommons.openedWhereItFellBack(fellBackTo, openedAt)) {
                    fellBack.set(null);
                }
                return true;
            } finally {
                lock.unlock();
            }
        }

        // False when this run was closed, and what the read returned is then left to a resume. Under the same lock as
        // close(), so a pause that saw nothing being delivered is never followed by a delivery on this run.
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
            lock.lock();
            try {
                delivering = null;
                stoppedDelivering.signalAll();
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

        // A resume that replaced this run keeps the position it set
        void fellBackUnlessReplaced(FellBack fellBack) {
            lock.lock();
            try {
                if (!replaced) {
                    currentStartAt.set(fellBack.to());
                    this.fellBack.set(fellBack);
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
                    fellBack.set(null);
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
                fellBack.set(null);
                return true;
            } finally {
                lock.unlock();
            }
        }

        // Under the lock close() takes, so a run is either closed before it counts as started or counts as started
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
        // starting
        void recordHeld(UnsupportedStartAtException refusal) {
            heldFor = refusal;
            startFailure = refusal;
            firstStart.recordHeld(refusal, number);
        }

        // The refusal itself, or a copy made of it
        boolean isHeldFor(UnsupportedStartAtException refusal) {
            UnsupportedStartAtException held = heldFor;
            return held != null && (refusal == held || refusal.getCause() == held);
        }

        void notHandedOver(RuntimeException failure) {
            notHandedOver = failure;
            firstStart.notHandedOver(number);
            startedLatch.countDown();
        }

        @Nullable RuntimeException notHandedOver() {
            return notHandedOver;
        }

        // Does nothing for a run that recorded no failure, because it had started or something else took it out of the map
        // first
        void releaseWaitersOfAFailedStart() {
            if (startFailure != null) {
                startedLatch.countDown();
                firstStart.failed(number);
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
        void cancel() {
            lock.lock();
            try {
                cancelled = true;
            } finally {
                lock.unlock();
            }
            try {
                close();
            } finally {
                presentAtSubscribe.cancel();
            }
        }

        // Marked before closing so the change-stream error this deliberately triggers is recognized as benign
        // (pause/cancel/shutdown) rather than an unexpected failure that should restart the subscription.
        void close() {
            MongoChangeStreamCursor<ChangeStreamDocument<Document>> openCursor;
            lock.lock();
            try {
                intentionallyClosed = true;
                openCursor = cursor;
            } finally {
                lock.unlock();
            }
            // Ends this run's wait for the runs it replaced, which no longer matters once it delivers nothing
            for (InternalSubscription run = previous; run != null; run = run.previous) {
                run.wakeWaiters();
            }
            readOfThePresent.close();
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

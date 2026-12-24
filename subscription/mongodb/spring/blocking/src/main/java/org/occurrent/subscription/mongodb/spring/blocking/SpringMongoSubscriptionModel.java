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

package org.occurrent.subscription.mongodb.spring.blocking;

import com.mongodb.MongoCommandException;
import com.mongodb.client.ChangeStreamIterable;
import com.mongodb.client.MongoCollection;
import io.cloudevents.CloudEvent;
import jakarta.annotation.PreDestroy;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.CommitOrderedSubscriptions;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.blocking.QuietPositionReportingSubscriptions;
import org.occurrent.subscription.api.blocking.RedeliveringSubscriptions;
import org.occurrent.subscription.api.blocking.IntrospectableSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.internal.DrainingSubscriptions;
import org.occurrent.subscription.api.blocking.internal.RetryExhaustingSubscriptions;
import org.occurrent.subscription.internal.ExecutorShutdown;
import org.occurrent.subscription.mongodb.blocking.changestream.internal.ChangeStreamSubscriptions;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.subscription.mongodb.spring.internal.ApplyFilterToChangeStreamOptionsBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.data.mongodb.UncategorizedMongoDbException;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.scheduling.concurrent.ConcurrentTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.occurrent.subscription.mongodb.spring.blocking.SpringMongoSubscriptionModelConfig.withConfig;

/**
 * This is a subscription that uses Spring's {@link MongoTemplate} to listen to changes from an event store. It reads
 * each subscription's change stream on a thread of its own from the configured executor.
 * This Subscription doesn't maintain the checkpoint, you need to store it yourself in order to continue the stream
 * from where it's left off on application restart/crash etc.
 * <p>
 * A subscription made while this model is stopped, or with {@link #subscribePaused(String, SubscriptionFilter, StartAt, Consumer)},
 * and started at the present, gets one attempt at asking MongoDB where the present is before {@code subscribe}
 * returns. When MongoDB answers, the events written after {@code subscribe} returns are delivered once the change
 * stream opens. While MongoDB can't be reached, {@code subscribe} waits for that attempt for as long as the driver's
 * timeouts allow. When the attempt fails, {@code subscribe} throws the failure, nothing is retried, and the
 * subscription id is free again. For a {@code StartAt.dynamic(..)} position {@code subscribe} returns instead, since
 * the position can resolve to a checkpoint, and its start is refused if it resolves to the present.
 */
@NullMarked
public class SpringMongoSubscriptionModel implements CheckpointAwareSubscriptionModel, IntrospectableSubscriptions, RepositionableSubscriptions, HistoryLossReportingSubscriptions, QuietPositionReportingSubscriptions, StartRefusalReportingSubscriptions, CommitOrderedSubscriptions, RedeliveringSubscriptions, RetryExhaustingSubscriptions, DrainingSubscriptions, SmartLifecycle {

    /**
     * {@code true} while {@code restartSubscriptionsOnChangeStreamHistoryLost} is off. With it on, the answer is
     * {@code false} because the model can skip events when it restarts at the present after losing history.
     * {@link #resumeSubscription(String)} describes when the model uses that setting.
     * <p>
     * A resumed subscription calls its action only once the call from before the pause has returned, however long that
     * takes, so no two calls for one subscription run at once. The pause itself still returns after a second.
     * <p>
     * A subscription started at the present records a position for the present before its change stream opens, so a
     * pause and resume, or a restart, opens there. That position is MongoDB's operation time, which a replica set and a
     * sharded cluster send with every reply. On a server that doesn't send it, the subscription reads the change stream
     * once and records the commit time of the event that read returns, or the resume token of an empty read. When the
     * read returns neither, the subscription can't start at the present. {@code subscribe(..)} still returns normally,
     * and {@code waitUntilStarted(..)} and {@code start(true)} throw an
     * {@code UnsupportedStartAtException}. A resume at {@link StartAt#now()} records its own position the same way,
     * when its change stream opens. A {@code StartAt.dynamic(..)} start does that read at the subscribe too, and when
     * the read returns neither, the start is refused the same way if its function resolves to the present as the change
     * stream opens. A resume at the present, or a restart from the present after the history was lost, that gets
     * neither holds the subscription paused instead, every handle returned up to the held run throws the
     * {@code UnsupportedStartAtException} from {@code waitUntilStarted(..)}, and a later resume asks again. A
     * subscription made while this model is stopped opens at the position recorded at the subscribe, so earlier events
     * count from the subscribe.
     */
    @Override
    public boolean deliversEveryEventInCommitOrder() {
        return subscriptions.deliversEveryEventInCommitOrder();
    }

    /**
     * {@code true}. A subscription's position moves past an event only once its action has returned normally, and an
     * action that throws {@code AttemptNotMade} is neither retried nor reported to the retry strategy's listeners. A
     * resume opens the change stream at the subscription's position, so the event is delivered again. Asking about a
     * subscription and starting the model never wait for an action, and a pause or a stop waits at most a second for a
     * running one.
     */
    @Override
    public boolean redeliversAnAttemptNotMade() {
        return true;
    }

    private static final Logger log = LoggerFactory.getLogger(SpringMongoSubscriptionModel.class);

    private final String eventCollection;
    private final TimeRepresentation timeRepresentation;
    private final MongoTemplate mongoTemplate;
    final Executor executor;
    // Whether this model made the executor itself, and so shuts it down
    private final boolean ownsExecutor;
    private final boolean autoStartup;
    private final ChangeStreamSubscriptions subscriptions;
    // The stillWanted of a two-argument canResumeFrom or globalCheckpoint running on this thread, for the one-argument method it calls
    private final ThreadLocal<BooleanSupplier> stillWantedOfTheCall = new ThreadLocal<>();

    /**
     * Create a blocking subscription using Spring. It will by default use a {@link RetryStrategy} for retries, with exponential backoff starting with 100 ms and progressively
     * go up to max 2 seconds wait time between each retry when reading/saving/deleting the checkpoint.
     *
     * @param mongoTemplate      The mongo template to use
     * @param eventCollection    The collection that contains the events
     * @param timeRepresentation How time is represented in the database, must be the same as what's specified for the EventStore that stores the events.
     */
    public SpringMongoSubscriptionModel(MongoTemplate mongoTemplate, String eventCollection, TimeRepresentation timeRepresentation) {
        this(mongoTemplate, withConfig(eventCollection, timeRepresentation));
    }

    /**
     * Create a blocking subscription using Spring
     *
     * @param mongoTemplate      The mongo template to use
     * @param eventCollection    The collection that contains the events
     * @param timeRepresentation How time is represented in the database, must be the same as what's specified for the EventStore that stores the events.
     * @param retryStrategy      A custom retry strategy to use if the {@code action} supplied to the subscription throws an exception
     */
    public SpringMongoSubscriptionModel(MongoTemplate mongoTemplate, String eventCollection, TimeRepresentation timeRepresentation, RetryStrategy retryStrategy) {
        this(mongoTemplate, withConfig(eventCollection, timeRepresentation).retryStrategy(retryStrategy));
    }

    /**
     * Create a blocking subscription using Spring
     *
     * @param mongoTemplate The mongo template to use
     * @param config        The configuration to use
     */
    public SpringMongoSubscriptionModel(MongoTemplate mongoTemplate, SpringMongoSubscriptionModelConfig config) {
        requireNonNull(mongoTemplate, MongoTemplate.class.getSimpleName() + " cannot be null");
        requireNonNull(config, SpringMongoSubscriptionModelConfig.class.getSimpleName() + " cannot be null");
        this.mongoTemplate = mongoTemplate;
        this.timeRepresentation = config.timeRepresentation;
        this.eventCollection = config.eventCollection;
        this.autoStartup = config.autoStartup;
        this.ownsExecutor = config.executor == null;
        this.executor = config.executor == null ? newTaskExecutor(config.virtualThreads) : config.executor;
        // Left stopped when autoStartup is false, so subscribe(..) holds every subscription paused and no change
        // stream is opened until the caller starts one
        this.subscriptions = new ChangeStreamSubscriptions(this, new ChangeStreams(), SpringMongoSubscriptionModel.class, log, config.timeRepresentation, config.retryStrategy,
                config.restartSubscriptionsOnChangeStreamHistoryLost, null, config.maxAwaitTime, config.autoStartup);
    }

    // False for an executor it can't ask, and for a Spring executor not yet initialized, which isn't shut down
    static boolean isShutDown(Executor executor) {
        try {
            return switch (executor) {
                case ExecutorService executorService -> executorService.isShutdown();
                case ThreadPoolTaskExecutor taskExecutor -> taskExecutor.getThreadPoolExecutor().isShutdown();
                case ThreadPoolTaskScheduler taskScheduler -> taskScheduler.getScheduledExecutor().isShutdown();
                case SimpleAsyncTaskExecutor taskExecutor -> !taskExecutor.isActive();
                case ConcurrentTaskExecutor taskExecutor -> isShutDown(taskExecutor.getConcurrentExecutor());
                default -> false;
            };
        } catch (IllegalStateException notInitialized) {
            return false;
        }
    }

    private static ThreadPoolTaskExecutor newTaskExecutor(boolean virtualThreads) {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setQueueCapacity(0);
        executor.setVirtualThreads(virtualThreads);
        executor.initialize();
        return executor;
    }

    // What the subscriptions ask of this model
    private final class ChangeStreams implements ChangeStreamSubscriptions.Model {
        @Override
        public ChangeStreamIterable<Document> watch(List<Bson> pipeline) {
            MongoCollection<Document> collection = mongoTemplate.getDb().getCollection(eventCollection);
            return pipeline.isEmpty() ? collection.watch(Document.class) : collection.watch(pipeline, Document.class);
        }

        @Override
        public Document runCommand(Document command) {
            return mongoTemplate.executeCommand(command);
        }

        @Override
        public void execute(Runnable task) {
            executor.execute(() -> {
                try {
                    task.run();
                } catch (RuntimeException e) {
                    // A refused checkpoint write or a retry strategy that gave up, both logged where delivery stopped.
                    // This model has never thrown either on the executor
                    log.debug("Delivery stopped for a subscription", e);
                }
            });
        }

        @Override
        public boolean executorIsShutDown() {
            return isShutDown(executor);
        }

        @Override
        public void shutdownExecutor() {
            // Five seconds for a running action to return, as in the native model, since the executor's own shutdown
            // interrupts it
            if (ownsExecutor) {
                ExecutorShutdown.shutdownSafely(((ThreadPoolTaskExecutor) executor).getThreadPoolExecutor(), 5, TimeUnit.SECONDS);
            }
        }

        @Override
        public Subscription subscription(String subscriptionId, CountDownLatch started, Supplier<@Nullable RuntimeException> startFailure) {
            return new SpringMongoSubscription(subscriptionId, started, startFailure, () -> subscriptions.isShutdown());
        }
    }

    // Takes the monitor itself while it registers the subscription, and asks MongoDB for the present without it
    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return subscriptions.subscribe(subscriptionId, () -> pipelineFor(filter), startAt, action, false);
    }

    /**
     * Holds the subscription paused as a subscription made while this model is stopped, so its change stream opens on
     * {@link #resumeSubscription(String)} or {@link #start(boolean) start(true)}. For a subscription started at the
     * present, this call asks MongoDB once where the present is before it returns, and when MongoDB answers, the
     * subscription is delivered the events written after this call returns. While MongoDB can't be reached, the call
     * waits for that attempt for as long as the driver's timeouts allow.
     * <p>
     * When the attempt fails, or throws an {@code Error}, this call throws it and the subscription id is free again.
     * The {@code RetryStrategy} doesn't ask again, since an answer after this call returned would skip what was written
     * in between, so subscribe again once MongoDB can be reached. For a {@code StartAt.dynamic(..)} position a failed
     * attempt is logged and this call returns, since the position can resolve to a checkpoint. When it resolves to the
     * present, {@code start(true)}, and {@code waitUntilStarted(..)} on the subscription this call or a resume returns,
     * throw an {@code UnsupportedStartAtException}, and the subscription id is free again.
     */
    // Takes the monitor itself while it registers the subscription, and asks MongoDB for the present without it
    @Override
    public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return subscriptions.subscribe(subscriptionId, () -> pipelineFor(filter), startAt, action, true);
    }

    private List<Bson> pipelineFor(@Nullable SubscriptionFilter filter) {
        return List.copyOf(ApplyFilterToChangeStreamOptionsBuilder.changeStreamPipeline(timeRepresentation, filter, Aggregation.DEFAULT_CONTEXT));
    }

    @Override
    public void cancelSubscription(String subscriptionId) {
        Runnable closeTheCursor;
        synchronized (this) {
            closeTheCursor = subscriptions.cancelSubscription(subscriptionId);
        }
        // Without the monitor, so a call for another subscription doesn't wait for a close that waits for the server
        closeTheCursor.run();
    }

    /**
     * Cancels every subscription and shuts down the executor this model made for itself. An executor given to
     * {@link SpringMongoSubscriptionModelConfig#executor(Executor)} is left running.
     */
    // Takes the monitor itself while it cancels, and waits for the executor without it
    @PreDestroy
    @Override
    public void shutdown() {
        subscriptions.shutdown();
    }

    /**
     * Asks the server for its operation time with {@code hostInfo}, and answers {@code null} when the server refuses
     * that command, as a shared Atlas cluster does. A transient failure, such as a lost connection, is retried with the
     * model's {@code RetryStrategy} and thrown when that strategy gives up or doesn't retry, when the model shuts down,
     * or when the calling thread is interrupted. The default strategy has no limit on attempts, and neither a
     * {@code stop()} nor a cancelled subscription ends the retry, so during an outage this call waits until MongoDB
     * answers, whether or not the client sets {@code timeoutMS}. A server selection timeout whose message names wrong
     * credentials or a certificate the client refuses is thrown at once. A catch-up's replay over an event store that
     * reports no live start calls {@link #globalCheckpoint(BooleanSupplier)} instead, whose {@code stillWanted} also ends it. Any other failure is
     * thrown at once. Every failed attempt is logged at warn level, or at debug level once the
     * model shuts down.
     */
    @Override
    public @Nullable Checkpoint globalCheckpoint() {
        BooleanSupplier stillWanted = stillWantedOfTheCall.get();
        return subscriptions.globalCheckpoint(stillWanted == null ? () -> true : stillWanted, () -> mongoTemplate.executeCommand(new Document("hostInfo", 1)),
                e -> e instanceof UncategorizedMongoDbException && e.getCause() instanceof MongoCommandException commandException ? commandException : null);
    }

    /**
     * {@link #globalCheckpoint()}, except that a transient failure is also thrown, instead of retried, once
     * {@code stillWanted} answers {@code false}. A catch-up's replay over an event store that reports no live start calls this
     * overload from its replay thread. It calls {@link #globalCheckpoint()}, so a subclass that overrides only that method is still called, and
     * {@code stillWanted} ends the retry when the override calls {@code super.globalCheckpoint()} on the same thread.
     */
    @Override
    public @Nullable Checkpoint globalCheckpoint(BooleanSupplier stillWanted) {
        return withStillWanted(stillWanted, this::globalCheckpoint);
    }

    /**
     * Opens a change stream at {@code checkpoint} and closes it again. Answers {@code false} when MongoDB refuses to
     * open it because the oplog no longer reaches back to {@code checkpoint}. When MongoDB can't find the event of a
     * resume token, with error 280, it opens at the time inside the token instead, as a subscription does, and throws
     * the error when the token holds no time. A transient failure, such as a lost
     * connection, is retried with the model's {@code RetryStrategy} and thrown when that strategy gives up or doesn't
     * retry, or when the model shuts down. Any other failure is thrown at once. Every failed attempt is logged at warn
     * level, or at debug level once the model shuts down.
     */
    @Override
    public boolean canResumeFrom(Checkpoint checkpoint) {
        BooleanSupplier stillWanted = stillWantedOfTheCall.get();
        return subscriptions.canResumeFrom(eventCollection, checkpoint, stillWanted == null ? () -> true : stillWanted);
    }

    /**
     * {@link #canResumeFrom(Checkpoint)}, except that a transient failure is also thrown, instead of retried, once
     * {@code stillWanted} answers {@code false}. A catch-up calls this overload from its replay thread. It calls
     * {@link #canResumeFrom(Checkpoint)}, so a subclass that overrides only that method is still called, and
     * {@code stillWanted} ends the retry when the override calls {@code super.canResumeFrom(checkpoint)} on the same
     * thread.
     */
    @Override
    public boolean canResumeFrom(Checkpoint checkpoint, BooleanSupplier stillWanted) {
        return withStillWanted(stillWanted, () -> canResumeFrom(checkpoint));
    }

    private <T extends @Nullable Object> T withStillWanted(BooleanSupplier stillWanted, Supplier<T> call) {
        BooleanSupplier outer = stillWantedOfTheCall.get();
        stillWantedOfTheCall.set(stillWanted);
        try {
            return call.get();
        } finally {
            if (outer == null) {
                stillWantedOfTheCall.remove();
            } else {
                stillWantedOfTheCall.set(outer);
            }
        }
    }

    // Life-cycle implementation

    /**
     * Pause an individual subscription. The change stream behind it is closed, but the position it has read to is
     * kept, so {@link #resumeSubscription(String)} can deliver events written while it was paused if MongoDB
     * still has its history. That method describes what happens when the history is gone.
     * <p>
     * An action call that is still running when this method returns holds back a resume of the subscription, which
     * waits for that call with no deadline before it delivers. An action that pauses and resumes its own subscription
     * and then waits for a later delivery therefore never returns.
     *
     * @see #resumeSubscription(String)
     */
    @Override
    public void pauseSubscription(String subscriptionId) {
        Runnable waitForTheRunningAction;
        synchronized (this) {
            requireNotShutdown(subscriptionId);
            waitForTheRunningAction = subscriptions.pauseSubscription(subscriptionId);
        }
        // Without the monitor, so a call for another subscription doesn't wait for the paused one's action
        waitForTheRunningAction.run();
    }

    /**
     * Resume a paused subscription. If a pause interrupted an earlier resume before it opened the change stream,
     * retry that pending position. Otherwise continue from the change-stream position the subscription reached.
     * <p>
     * Delivery is <i>at least once</i> across a pause: an event whose handler had not finished when the subscription
     * was paused, and every event another consumer of the same subscription id handled in the meantime, is handed to
     * this handler again on resume. That is deliberate, since wasted work is the cheaper mistake, and it means
     * handlers must be idempotent. For a subscription started at the present, this model asks MongoDB for its
     * operation time once {@code subscribe(..)} has registered it, on the executor while the model runs and before
     * {@code subscribe(..)} returns otherwise, or reads the change stream once when
     * the reply has none, and records the answer as that subscription's position before its change stream opens. A
     * pause doesn't stop the question, so one paused before it handled any event, even before MongoDB answered, resumes
     * from that position, and the events written since are delivered too, as long as the oplog still holds it.
     * When the read returns neither an event nor a resume token, the subscription can't start at the
     * present. {@code subscribe(..)} still returns, and {@code waitUntilStarted(..)} and {@code start(true)} throw an
     * {@code UnsupportedStartAtException}. A resume at {@link StartAt#now()} through
     * {@link #resumeSubscription(String, StartAt)} records its own position the same way, when its change stream opens.
     * <p>
     * A subscription whose {@code RetryStrategy} gave up opening its change stream, or delivering an event, still
     * counts as running, and pausing it and then resuming it starts it again. The give-up is logged as an error. When
     * the strategy gives up asking MongoDB where the present is for a subscription started at the present, or for one
     * whose {@code StartAt.dynamic(..)} position then resolves to the present, its change stream doesn't open and its
     * start is refused, as when MongoDB gives no position. {@code waitUntilStarted(..)} and {@code start(true)} then
     * throw an {@code UnsupportedStartAtException} whose cause is the last error, and the id can be subscribed again.
     * A dynamic position that resolves to a checkpoint opens there.
     * <p>
     * If a rewind was paused before its change stream opened, this call retries that rewind. If the rewind
     * returns a checkpoint with no MongoDB operation time or resume token, the resume handle throws
     * {@code UnsupportedStartAtException} from {@code waitUntilStarted(..)} and the subscription stays paused.
     * This ends the pending rewind. The next plain resume tries the last handled checkpoint and continues after it
     * if MongoDB still has its history. If every event is needed, keep the subscription paused and recover with
     * a catch-up replay before live delivery.
     * <p>
     * If MongoDB reports lost change stream history, a history-loss listener can take over. When all listeners asked
     * about the loss return normally without taking over or none is asked,
     * {@code restartSubscriptionsOnChangeStreamHistoryLost} applies. With it on, the model tries to restart at the
     * present. A restart there skips the events between the lost checkpoint and the new start. With it off, the
     * model frees the id and {@code waitUntilStarted(..)} on the original subscription handle and the new resume
     * handle throws {@code UnsupportedStartAtException} with the lost checkpoint.
     * <p>
     * If a listener throws before taking over, look for the warning that a listener failed when asked about the
     * loss. If the retry strategy gives up, the worker stops and the id stays in {@link #subscriptionIds()} without
     * a history-loss refusal.
     * <p>
     * Pause the registration for catch-up recovery. If skipping events is acceptable, fix the listener before
     * pausing and resuming it. To reuse the id, call {@link #cancelSubscription(String)} before subscribing again.
     * <p>
     * That is what this call does on its own. A {@code DurableSubscriptionModel} wrapping this model calls
     * {@link #resumeSubscription(String, StartAt)} with a stored checkpoint instead whenever one exists, so a
     * subscription reached that way can resume somewhere else entirely, for example the position a competing
     * consumer's other node advanced to while this one held no lease.
     * <p>
     * The resumed subscription waits, with no deadline, until an action call from before the pause has returned, and
     * only then delivers. An action that pauses and resumes its own subscription and then waits for a later delivery
     * therefore never returns.
     *
     * @see #pauseSubscription(String)
     * @see #resumeSubscription(String, StartAt)
     */
    // Takes the monitor itself while it resumes, and hands the resumed subscription to the executor without it
    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        requireNotShutdown(subscriptionId);
        return subscriptions.resumeSubscription(subscriptionId, null);
    }

    /**
     * Resume a paused subscription at {@code startAt}, instead of the change-stream position it had read to. A
     * checkpoint the change stream can't open at, such as a catch-up's position ({@code GlobalCheckpoint}) or a time,
     * resumes from the position it had read to, as {@link #resumeSubscription(String)} does, since opening the change
     * stream at the present would skip what was written while the subscription was paused. So does a dynamic
     * {@code startAt} each time it resolves to such a checkpoint.
     * <p>
     * If a dynamic {@code startAt} throws {@code UnsupportedStartAtException} for a catch-up checkpoint while
     * the resume is opening the stream, the model removes the subscription if that run is still marked running.
     * The original subscription handle and the resume handle throw the refusal once the id is free.
     * <p>
     * A {@code startAt} at the present records its position when the resumed change stream opens, from MongoDB's
     * operation time or from one read of the change stream, as a subscription started at the present does. When that
     * read returns neither an event nor a resume token, {@code waitUntilStarted(..)} on the handle this call returns
     * throws an {@code UnsupportedStartAtException}, and the subscription stays in this model, paused. A later
     * {@link #resumeSubscription(String)} reads the change stream again, and a subscribe with the same id throws a
     * {@code DuplicateSubscriptionIdException} until {@code cancelSubscription(id)} frees it.
     * <p>
     * If the checkpoint's MongoDB operation time or resume token is null, the subscription stays paused.
     * The call throws {@code UnsupportedStartAtException} for a fixed checkpoint that fails validation.
     * When the worker finds the invalid checkpoint, {@code waitUntilStarted(..)} on the resume handle throws.
     * <p>
     * A rewind stays pending if you pause it before its change stream opens, even if the model has read the
     * present for it. If this call's start returns the pending dynamic {@code StartAt} itself, a refusal of
     * its checkpoint ends the rewind. If this call's start supplies the refused checkpoint directly or by
     * calling the pending rewind's {@code get(..)}, the earlier rewind stays pending. A plain resume retries
     * it and can report the same refusal. Pass a start with a valid checkpoint to resume without retrying the rewind.
     * <p>
     * With no rewind pending after the refusal, {@link #resumeSubscription(String)} waits for any action still
     * running before it tries to open at the last handled checkpoint. The recovery handle can report started
     * during that wait. If MongoDB has lost that checkpoint's history, the history-loss handling described in
     * {@link #resumeSubscription(String)} applies.
     * <p>
     * The resumed subscription waits, with no deadline, until an action call from before the pause has returned, and
     * only then delivers. An action that pauses and resumes its own subscription and then waits for a later delivery
     * therefore never returns.
     *
     * @see RepositionableSubscriptions#resumeSubscription(String, StartAt)
     */
    // Checks startAt before it takes the monitor, takes the monitor itself while it resumes, and hands the resumed
    // subscription to the executor without it
    @Override
    public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
        requireNonNull(startAt, "StartAt cannot be null");
        subscriptions.checkResumePosition(subscriptionId, startAt);
        requireNotShutdown(subscriptionId);
        return subscriptions.resumeSubscription(subscriptionId, startAt);
    }

    /**
     * {@code false} for a checkpoint the change stream can't open at, such as a catch-up's position
     * ({@code GlobalCheckpoint}, {@code CatchupTimeCheckpoint}) or a {@code TimeBasedCheckpoint}. A subscribe at a
     * catch-up's position is refused, a subscribe at a {@code TimeBasedCheckpoint} starts at the present, and a resume at
     * any of them goes on from the position the subscription has read to.
     */
    @Override
    public boolean restartsAt(Checkpoint checkpoint) {
        return !MongoCommons.opensAtThePresent(StartAt.checkpoint(checkpoint));
    }

    // A model that is shut down has no subscriptions, so it answers as for an id it never had
    private void requireNotShutdown(String subscriptionId) {
        if (subscriptions.isShutdown()) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
    }

    /**
     * Synchronized so a caller doesn't see the ids of a model that {@link #shutdown()} has already flagged as shut down
     * but not yet cleared.
     */
    @Override
    public synchronized Set<String> subscriptionIds() {
        return subscriptions.subscriptionIds();
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        return subscriptions.isRunning(subscriptionId);
    }

    @Override
    public boolean isPaused(String subscriptionId) {
        return subscriptions.isPaused(subscriptionId);
    }

    @Override
    public boolean hasStoppedOpening(String subscriptionId, Subscription resumed) {
        return subscriptions.hasStoppedOpening(subscriptionId, resumed);
    }

    @Override
    public Optional<CompletableFuture<Void>> drained(String subscriptionId) {
        return subscriptions.drained(subscriptionId);
    }

    // SmartLifecycle

    /**
     * Start the model and, when {@code resumeSubscriptionsAutomatically} is {@code true}, resume every paused
     * subscription and wait until each has started. Pausing, cancelling and listing subscriptions keep working while it
     * waits.
     * <p>
     * The model resumes them itself, not through {@link #resumeSubscription(String)}, so an override of that method
     * isn't called for them. A subclass that wants to see each resume overrides this method, calls
     * {@code super.start(false)} and then calls {@code resumeSubscription(id)} for each paused id. Each resumed
     * subscription is handed to the executor from a thread of its own, so an executor that runs a task on the thread
     * that hands it over, such as a {@code SyncTaskExecutor}, runs that change stream on that thread rather than on the
     * caller of this method.
     * <p>
     * The wait for a subscription ends early when it's paused or cancelled, when the model shuts down, or when its
     * change stream won't open at all because its {@code RetryStrategy} gave up. A subscription whose change stream history
     * was lost as it opened, and which then waits for an action call made before it was paused, counts as started, so
     * this method returns also when that action call is the one that called it.
     * <p>
     * A wait throws for a start position the model refuses, for a subscription at the present when MongoDB gives
     * neither an operation time nor a change stream position, and for a history-loss refusal as the stream opens
     * or with its first reply through a mongos. That refusal happens with restarts off if all listeners asked
     * about the loss return normally without taking over or none is asked.
     * {@link #resumeSubscription(String)} describes how to recover if listener retries give up.
     * <p>
     * Through a mongos, a subscription that starts at a stored position, or at the present that
     * {@code subscribe(..)} read for it before this call, counts as started
     * once its change stream's first reply came, so the wait can take up to
     * {@code maxAwaitTime} longer, or the server's default wait when none is configured. When a resume or a wait
     * throws, every other subscription
     * is still resumed and waited for, and then this method throws the first exception with the others added as
     * suppressed.
     * <p>
     * A subscription made while the model is stopped is paused until this call or a resume starts it. For one given
     * {@link StartAt#now()}, no position, or a {@code StartAt.dynamic(..)} position that resolves to one of those,
     * {@code subscribe(..)} asks MongoDB once for its operation time, or reads the change stream once when the reply has
     * none, before it returns. The subscription starts at that position, so an event written after
     * {@code subscribe(..)} returns is delivered to it. While MongoDB can't be reached, it waits for that attempt for
     * as long as the driver's timeouts allow. When the attempt fails, {@code subscribe(..)} throws and nothing is
     * registered. A {@code StartAt.dynamic(..)} position is registered all the same, and this method throws an
     * {@code UnsupportedStartAtException} for it when it resolves to the present. With
     * {@code resumeSubscriptionsAutomatically} this method waits for the answer when it opens the change stream at it,
     * and so waits for an attempt that a {@code subscribe(..)} on another thread is still making.
     */
    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        subscriptions.start(resumeSubscriptionsAutomatically);
    }

    // Takes the monitor itself while it pauses, and waits for the running actions without it
    @Override
    public void stop() {
        subscriptions.stop();
    }

    @Override
    public void start() {
        start(true);
    }

    @Override
    public boolean isRunning() {
        return subscriptions.isRunning();
    }

    @Override
    public boolean isAutoStartup() {
        return autoStartup;
    }

    @Override
    public void addHistoryLossListener(HistoryLossListener listener) {
        subscriptions.addHistoryLossListener(listener);
    }

    @Override
    public void removeHistoryLossListener(HistoryLossListener listener) {
        subscriptions.removeHistoryLossListener(listener);
    }

    @Override
    public void addStartRefusalListener(StartRefusalListener listener) {
        subscriptions.addStartRefusalListener(listener);
    }

    @Override
    public void removeStartRefusalListener(StartRefusalListener listener) {
        subscriptions.removeStartRefusalListener(listener);
    }

    /**
     * True while the subscription is still held paused for {@code refusal}, the instance passed to the listener, since
     * it got no position to open its change stream at the present. A resume, a {@code start(true)}, a cancel and a
     * shutdown end that hold.
     */
    @Override
    public boolean isHeldPausedFor(String subscriptionId, UnsupportedStartAtException refusal) {
        return subscriptions.isHeldPausedFor(subscriptionId, refusal);
    }

    @Override
    public void addQuietPositionListener(QuietPositionListener listener) {
        subscriptions.addQuietPositionListener(listener);
    }

    @Override
    public void removeQuietPositionListener(QuietPositionListener listener) {
        subscriptions.removeQuietPositionListener(listener);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", SpringMongoSubscriptionModel.class.getSimpleName() + "[", "]")
                .add("eventCollection='" + eventCollection + "'")
                .add("timeRepresentation=" + timeRepresentation)
                .add("executor=" + executor)
                .add("autoStartup=" + autoStartup)
                .add(subscriptions.toString())
                .toString();
    }
}

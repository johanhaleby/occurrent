/*
 * Copyright 2020 Johan Haleby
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

package org.occurrent.subscription.reactor.durable;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.StartPositionAlreadyPinnedException;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionModelShutdownException;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.reactor.*;
import org.occurrent.subscription.api.reactor.internal.CancellableRegistration;
import org.occurrent.subscription.api.reactor.internal.NativeRun;
import org.occurrent.subscription.api.reactor.internal.NativeRuns;
import org.occurrent.subscription.api.reactor.internal.ReadGates;
import org.occurrent.subscription.api.reactor.internal.RestartPositionStoringListener;
import org.occurrent.subscription.internal.CheckpointCandidate;
import org.occurrent.subscription.internal.GoverningCheckpoint;
import org.occurrent.subscription.api.reactor.internal.CheckpointGeneration;
import org.occurrent.subscription.internal.NewerCheckpointRefusal;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.util.predicate.EveryN;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.Exceptions;
import reactor.core.Scannable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SequencedMap;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.occurrent.subscription.CheckpointAwareCloudEvent.getCheckpointOrThrowIAE;

/**
 * Wraps a {@link CheckpointAwareSubscriptionModel} and adds persistent checkpoint support, making a
 * subscription durable: it resumes from the last stored position across restarts and stores the position after each
 * successful {@code action}.
 * <p>
 * It is a transparent decorator that itself implements {@link SubscriptionModel} ({@link Subscribable} plus
 * {@link SubscriptionModelLifeCycle}) and {@link CheckpointAwareSubscriptionModel}, so a {@code Durable(delegate)} chain
 * composes uniformly and can be handed to
 * the reactive subscription DSLs and to lifecycle management, mirroring the blocking {@code DurableSubscriptionModel}.
 * The named {@link #subscribe(String, SubscriptionFilter, StartAt, Function)} method behaves in one of two ways,
 * decided by what the wrapped model offers.
 * <p>
 * When the wrapped model manages named subscriptions of its own, in other words when it is a
 * {@link SubscriptionModel}, this model hands the subscription to it and adds only the durable position handling,
 * exactly as the blocking {@code DurableSubscriptionModel} does. Everything the wrapped model already does for a named
 * subscription therefore still applies, so the wrapped model refuses an unsupported {@link SubscriptionFilter} and
 * retries a failing action rather than ending the subscription. A checkpoint save of this model that storage refuses
 * because another node stored a newer checkpoint for the id is not retried, since no later attempt can succeed. This
 * can happen after a subscribe took over the checkpoint delete of a cancel of the id. The subscription then stops
 * running, the wrapped model logs the refusal at ERROR with the id, the write condition and the stored version, and the
 * id can be subscribed to again. This model also cancels the subscription in the wrapped model, so one paused when the
 * refusal comes in cannot be resumed. Its life cycle is the wrapped model's life cycle, so pausing, resuming, cancelling, stopping and
 * starting are all forwarded, and so is {@link #shutdown()}. Give each durable model its own wrapped model on this
 * path: two durable models sharing one would stop and shut down each other's subscriptions.
 * <p>
 * When the wrapped model offers only the plain (cold)
 * {@link CheckpointAwareSubscriptionModel#subscribe(SubscriptionFilter, StartAt)} primitive, which is a model written
 * outside this repository since #547 and #550 made every reactor catch-up model a named one,
 * this model drives that primitive itself and manages the life cycle. A failing action is not
 * retried on that path and an unsupported filter is reported when the subscription starts rather than when it is
 * created, because there is no named subscription underneath to inherit either from. See issue #547.
 * <p>
 * Either way the start position is resolved from storage when the caller asks for the subscription-model default, and
 * the position is persisted after each event per {@link ReactorDurableSubscriptionModelConfig}.
 * <p>
 * The stored position is kept for the subscription id alone. A subscription id subscribed again with
 * another filter resumes from that position, so it misses the events written before it that only the new filter
 * matches. To build the subscription again from the beginning, subscribe it under a new subscription id.
 * <p>
 * The first position recorded for a subscription id is written with
 * {@link org.occurrent.subscription.CheckpointWriteCondition#ifAbsent() ifAbsent()}, so a registration that found
 * nothing stored, read its position and then lost that write is refused with
 * {@link StartPositionAlreadyPinnedException} rather than started from a position it never read. A position that was
 * already stored when this model read for it is taken without a word, as before, so a node joining a subscription
 * another has been running is untouched. The refusal is signalled on {@link Subscription#waitUntilStarted()}, with an
 * {@code ERROR} logged. Where the wrapped model manages named subscriptions, the first position is recorded only once
 * that model has taken the subscribe, so there a refusal also cancels the subscription in the wrapped model. A storage
 * that answers {@code false}
 * from {@link CheckpointStorage#evaluatesWriteConditionsFor(String)} cannot be written to conditionally, so two nodes
 * recording a first position at the same moment could overwrite each other's and lose the events between the two
 * positions. That registration is refused the same way, with {@link IllegalStateException}, before anything is written
 * for it. Every reactor storage Occurrent ships evaluates write conditions.
 * {@link ReactorDurableSubscriptionModelConfig#startWhenFirstPositionCanBeOverwritten(boolean)} writes the first
 * position unconditionally instead, logged at {@code WARN}, accepting that loss. See ADR 89. A {@code save(..)} for that first
 * position answering nothing, rather than the checkpoint it wrote, refuses the registration the same way, with
 * {@code IllegalStateException} naming the storage and the position it tried to record, since nothing then shows
 * whether the write reached storage.
 * <p>
 * A registration that asks for {@link StartAt#subscriptionModelDefault()} and has no checkpoint stored is recorded
 * from where the feed is when it registers, so that starting it later still delivers what was written while it waited.
 * A read of that position that fails, and one that answers nothing, refuse the registration the same way.
 * Answering nothing is the wrapped model's documented way of reporting a problem it cannot
 * resolve, not a position, which is why it refuses rather than falling back to
 * {@link StartAt#now()}. A wrapped model applies a start position when it opens its feed rather than when it is handed
 * one, so falling back would begin wherever the feed had reached by then and skip what the read exists to keep. That
 * holds whether this model is running or stopped, which is also how the blocking
 * {@code ManualStartSubscriptionModel} answers a {@code null} position from 0.33.0 on, and a subscription registered
 * while stopped is not read for again when it starts, since a position read then is a position later than the
 * registration.
 * <p>
 * Where this model hands the subscription to a wrapped model that manages named subscriptions, a subscribe from the
 * subscription-model default, or from a dynamic start position that answers it, does not wait for storage. It reads the
 * stored checkpoint, and where none is stored, where the feed was at the call, and hands the subscription to the
 * wrapped model once that read answers, on a thread of this model's own. Unless the subscribe waits, before asking its
 * dynamic start position, for a checkpoint that a cancel of the id read to delete to be written back, the call
 * subscribes to {@link CheckpointAwareSubscriptionModel#globalCheckpointAsOfNow()} of the wrapped model on the calling
 * thread before it returns. So a wrapped model whose {@code globalCheckpointAsOfNow()} blocks when subscribed to
 * blocks the call, and an implementation of that method should not block when subscribed to. The read of {@code
 * ReactorMongoSubscriptionModel} doesn't. A subscribe that waits for such a write back doesn't subscribe to the read
 * before the write back has ended.
 * The call still takes an internal lock of this model and asks the wrapped model which ids it holds, which {@code
 * ReactorMongoSubscriptionModel} answers under its own monitor, so the call can wait while another call holds either
 * of them. A dynamic start position is asked on the calling thread before that read is subscribed to, unless the
 * subscribe waits for such a write back, and the call waits for whatever its function waits for. So over {@code
 * ReactorMongoSubscriptionModel}, a subscribe from the subscription-model default made on a thread that must not wait
 * for storage, such as the Netty event loop thread that delivers the answer of that read, doesn't wait for it. Where
 * nothing is stored, the subscription starts from what {@code globalCheckpointAsOfNow()} answers, which is no later
 * than where the feed was at the call, however late the read answers. {@code ReactorMongoSubscriptionModel} answers
 * for the call within the limits its {@code globalCheckpointAsOfNow()} documents.
 * <p>
 * A dynamic start position that answers {@link StartAt#now()}, itself or through another dynamic start position, is
 * handed over the same way, from what {@code globalCheckpointAsOfNow()} answers for the call, without reading a
 * checkpoint from storage. That read is taken before the function runs, so the subscription delivers what was written
 * while the function ran. A read that fails is read again, with a {@code WARN} for each failed read, and the
 * subscription waits without starting until a read answers or a cancel of the id or a {@link #shutdown()} ends the
 * wait. When the read has failed before the hand-over waits for it, the hand-over reads again at once. After each
 * failed read that the hand-over waited for, it waits before it reads again. The first wait is between 100 and 150
 * milliseconds, and the waits about double from there, up to 5 seconds, which the seventh wait is the first that can
 * reach. When {@code globalCheckpointAsOfNow()} throws instead of returning a {@code Mono}, nothing is read,
 * {@link Subscription#waitUntilStarted()} fails with what it threw, and the id is free to subscribe again. A read that
 * answers nothing fails {@link Subscription#waitUntilStarted()}, as described below, since the hand-over comes after
 * the call returned and starting from {@link StartAt#now()} there would skip what was written in between. Each of these
 * holds for a subscribe that waits for a checkpoint that a cancel of the id read to delete to be written back too. With
 * {@link ReactorDurableSubscriptionModelConfig#startWhenNoStartPositionCanBeRecorded(boolean)}, a read that answers
 * nothing hands the subscription over at {@link StartAt#now()} instead, and the subscription skips what was written
 * before the hand-over.
 * <p>
 * Until the hand-over, this model answers {@link #pauseSubscription(String)}, {@link #resumeSubscription(String)},
 * {@link #isRunning(String)}, {@link #isPaused(String)} and {@link #subscriptionIds()} for that subscription itself,
 * and the wrapped model gets the state asked for once it has the subscription. When the subscribe is refused at the
 * hand-over because the wrapped model holds a subscription of the id already, a pause or a resume made meanwhile goes
 * to that subscription instead, and a stop or a start reached the wrapped model anyway. A refusal of the wrapped model,
 * an unsupported filter or a duplicate id for example, a read for the subscription-model default that fails and a start
 * position that cannot be recorded each fail {@link Subscription#waitUntilStarted()} of the subscription
 * {@code subscribe(..)} returned, with an {@code ERROR} logged. The start position is recorded only once the wrapped
 * model has taken the subscribe, so a subscribe it refuses stores nothing for the id. A cancel of the id or a
 * {@link #shutdown()} ends the wait, and a read for one id does not hold up another id. While the read has not
 * answered, a {@code WARN} is logged every 10 seconds.
 * <p>
 * The hand-over also waits until each cancel, pause or resume that this model sent the wrapped model for the id has
 * ended, since the wrapped model takes such a call by id and would apply it to the subscription handed over. While it
 * waits, a {@code WARN} is logged each time another 10 seconds have passed since the hand-over first checked for such a
 * call, also when it waits once before the read and once after it. A subscribe that doesn't wait for a write back makes
 * that check on a Reactor {@code boundedElastic} thread that the call hands it to, before storage is read. One that waits
 * for a write back makes it after the write back has ended and its dynamic start position has answered. A cancel of
 * the id or a {@link #shutdown()} ends this wait too. When the wrapped model never ends such a call, the subscription is not
 * handed over until a cancel of the id or a shutdown ends the wait.
 * <p>
 * A subscribe from the subscription-model default, or from a dynamic start position that answers {@link StartAt#now()},
 * throws {@link DuplicateSubscriptionIdException} at the call when the wrapped model reports the id, from
 * {@link IntrospectableSubscriptions#subscriptionIds()} where it lists its ids and from {@code isRunning(..)} or
 * {@code isPaused(..)} where it doesn't. It throws there too while another subscribe of the id waits to be handed over
 * or is being handed over, while this model starts a subscription of the id in the wrapped model again, and while a
 * call this model sent the wrapped model for the id is under way. A duplicate the check at the call misses fails
 * {@link Subscription#waitUntilStarted()} instead, once it is refused at the hand-over. A wrapped model that doesn't
 * list its ids can answer {@code false} from both for a subscription it moves between running and paused, and then the
 * check misses a subscription that this model handed over to it earlier.
 * <p>
 * Where this model hands subscriptions to a wrapped model that manages named subscriptions, every {@code subscribe(..)}
 * asks that model whether it holds the id, whatever the start position. When asking the wrapped model whether it holds
 * the id throws, any {@code subscribe(..)} of the id throws what it threw, at the call, and the wrapped model doesn't get
 * the subscribe. Only an {@link UnknownSubscriptionException} from {@code isRunning(..)} or {@code isPaused(..)} counts
 * as the wrapped model not holding the id, so a wrapped model of your own answers {@code false} for an id it doesn't
 * hold, or throws that exception.
 * <p>
 * Where this model drives the subscription itself, no call waits for that read, on any thread. The read asks
 * {@link CheckpointAwareSubscriptionModel#globalCheckpointAsOfNow()} of the wrapped model, which answers with a
 * position no later than where the feed was when the call was made, however late it answers, within the limits that
 * model documents. So the subscription delivers what was written after the call returned. A subscription from
 * {@link StartAt#now()} begins from such a read of its subscribe too, so one registered on a stopped model, or paused
 * before it started, delivers what was written after the subscribe once it starts. A dynamic start position that
 * answers {@link StartAt#now()} begins from such a read of the call that first starts the subscription. When that read
 * answers nothing, the subscription opens its feed at {@link StartAt#now()} each time it starts, as in 0.33.0. When it
 * fails, it is read again, with a {@code WARN} for each failed read. Until a read answers, a start or a resume waits
 * for the read that runs, or starts one at once when none runs. After each failed read that it waited for, it waits
 * before it reads again. The first wait is between 100 and 150 milliseconds, and the waits about double from there, up
 * to 5 seconds, which the seventh wait is the first that can reach. The subscription keeps trying until the read
 * answers or the subscription is cancelled, paused, stopped or shut down, and the next start or resume begins again
 * from the first wait. When {@code globalCheckpointAsOfNow()} throws instead of returning a {@code Mono}, nothing is
 * read, and {@link Subscription#waitUntilStarted()} fails with what it threw when the subscription starts. For one
 * registered on a stopped model, that is when {@code start()} or {@link #resumeSubscription(String)} starts it, and
 * after {@code start(false)} it stays paused until it is resumed. The id is then free to subscribe again. A read that
 * is slow to answer is waited for however long it takes, with a {@code WARN} every 10 seconds while the subscription
 * waits, and so is the read for a subscription from the subscription-model default. A subscription from
 * {@link StartAt#now()} has at most one such read running, which every start and resume of it waits for instead of
 * asking again. A cancel of the subscription or a {@link #shutdown()} cancels the read, and a pause or a stop does not.
 * A subscription whose read never answers does not start, and holds up neither a call nor another subscription. A
 * dynamic start position on a stopped model is asked only once the model is started, and when it answers the
 * subscription-model default, the subscription starts from where the feed was at the subscribe, since the subscribe
 * reads that in case it does.
 * <p>
 * Where this model drives the subscription itself, the function of a dynamic start position runs on a thread of this
 * model's own, and {@code subscribe(..)}, {@link #resumeSubscription(String)} and {@link #start(boolean)} return before
 * the function answers. So a function that blocks holds up neither the caller nor the model's other subscriptions.
 * A pause cannot stop a function that blocks, so each subscription has at most one call of its function running. A
 * subscribe, a resume or a start of the id while an earlier call has not returned asks the function once that call
 * returns, unless the subscription was paused, stopped or cancelled meanwhile, and logs a {@code WARN} while it waits.
 * {@link Subscription#waitUntilStarted()} completes once the subscription has started at the position it answered, and
 * fails with what the function throws, which is logged at {@code ERROR}. After a subscribe the id is then free to
 * subscribe again, and after a resume or a start the subscription stays paused and can be resumed again. The function
 * doesn't see the caller's thread-locals, such as the MDC.
 * <p>
 * The refusal is signalled on {@link Subscription#waitUntilStarted()}. When the wrapped model manages named
 * subscriptions of its own, that is the handle {@code subscribe(..)} returned, with an {@code ERROR} logged. When this
 * model drives the cold primitive itself, it is the handle {@link #resumeSubscription(String)} returns, and the
 * registration handle as well once that registration asked for the model default and storage has confirmed it holds
 * nothing. A read that fails on the way there is logged at {@code WARN}, since a subscription with a checkpoint
 * already stored, or a start position of its own, still starts fine despite it.
 * A storage that cannot be read leaves the registration handle waiting rather than reporting a refusal the start may
 * not make. Starting a refused subscription is what drops it, so it is registered again rather than resumed, and one
 * that was never started holds its id until {@link #cancelSubscription(String)} releases it.
 * {@link #start(boolean)} keeps starting the rest.
 * <p>
 * Two registrations are left alone by all of that. One that names its own {@link StartAt}, {@link StartAt#now()}
 * included, is never refused by a read of where the feed is, since this model records no position for it and the
 * caller has said where to begin. One that already has a checkpoint stored begins from that checkpoint, which is read when the subscription
 * starts and settles the question before the registration read is consulted, so it starts even when that read could
 * not answer. A subscribe on a running model asks storage first and asks the wrapped model where its feed is only
 * when storage holds nothing.
 * <p>
 * A {@link StartAt#dynamic(java.util.function.Supplier) dynamic} start position may answer the model default too, and
 * which of the two it answers decides whether the registration is refused. When the wrapped model manages named
 * subscriptions of its own, the function is asked where
 * {@link #subscribe(String, SubscriptionFilter, StartAt, Function)} is called and what it throws comes out of that
 * call. When it answers the model default or {@link StartAt#now()}, the subscription is handed over once the read
 * answers, as described above, and a refusal fails the handle that call returned. When this model drives the cold
 * primitive itself the function is resolved only once the subscription actually starts. A registration made while
 * running starts immediately, so the refusal comes out on the handle
 * {@link #subscribe(String, SubscriptionFilter, StartAt, Function)} itself returns. One made while stopped leaves that
 * handle waiting instead, and the refusal comes out later, when {@link #start(boolean)} or
 * {@link #resumeSubscription(String)} starts the subscription. It ends the wait of that handle, and of the handle
 * {@link #resumeSubscription(String)} returns when that call started it.
 * <p>
 * {@link ReactorDurableSubscriptionModelConfig#startWhenNoStartPositionCanBeRecorded(boolean)} turns the
 * refusals above into a start without a recorded position, accepting the loss window it documents.
 * <p>
 * When the wrapped model implements {@link HistoryLossReportingSubscriptions}, this model passes the listeners and
 * {@link #subscribeFailingIfStartLost(SubscriptionFilter, StartAt)} and {@link #subscribeFailingOnHistoryLoss(SubscriptionFilter, StartAt)}
 * to it. When this model hands its subscriptions to a
 * wrapped model that implements {@link RepositionableSubscriptions}, it resumes a subscription at a given position
 * there. So a catch-up subscription model that wraps this model takes over a subscription whose live start the wrapped model
 * loses as it opens, and the wrapped model doesn't restart that subscription from the present. A subscription handed
 * over at a position stores no checkpoint before its first event, so none is stored while the catch-up replays again.
 * The resume at the live start, once the replay has ended, stores that position before the wrapped model resumes
 * there, as {@link #resumeSubscription(String, StartAt)} describes.
 * <p>
 * Apart from that override, a subscription from the subscription-model default stores its start position before it
 * handles its first event, and it is durable from then on. Should the process end before that, it is as if the
 * subscribe never ran, and the next subscribe of the id starts as a new subscription would. A subscribe of the id
 * that comes once the {@code Mono} that {@link #cancelSubscription(String)} returned has completed starts as a new one
 * too.
 * <p>
 * Note that this implementation stores the checkpoint after _every_ action by default. If you have a lot of
 * events and duplication is not that much of a deal, consider changing this behavior by supplying an instance of
 * {@link ReactorDurableSubscriptionModelConfig}.
 */
@NullMarked
public class ReactorDurableSubscriptionModel implements CheckpointAwareSubscriptionModel, SubscriptionModel, IntrospectableSubscriptions, HistoryLossReportingSubscriptions,
        RepositionableSubscriptions, CancellableRegistration, ReadGates, NativeRuns {
    private static final Logger log = LoggerFactory.getLogger(ReactorDurableSubscriptionModel.class);
    // How long a failed delete of a cancelled subscription's checkpoint waits before it is tried again, about
    // doubling up to the longest, with jitter
    private static final Duration FIRST_DELETE_RETRY_AFTER = Duration.ofMillis(100);
    private static final Duration LONGEST_DELETE_RETRY_AFTER = Duration.ofSeconds(5);
    // How often a subscription that waits for a read of where the feed was logs that it still waits. The read keeps
    // running, however long it takes.
    private static final Duration STILL_WAITING_FOR_A_POSITION_READ_EVERY = Duration.ofSeconds(10);
    private static final int START_POSITION_CALLS_PER_ID = 2;
    // A new thread for each dynamic start position asked, so a function that blocks holds up no other, however many
    // block. Java 24 and later use a virtual thread, since platform threads could run into the thread limit of the
    // process. Java 21 to 23 use a platform daemon thread, since a virtual thread that blocks inside synchronized keeps
    // its carrier thread there, and a few such functions would stall all other virtual threads. A shared pool such as
    // boundedElastic would queue later answers once its cap is reached. A subscribe has at most one such call at a time,
    // see startPositionCalls, and an id at most START_POSITION_CALLS_PER_ID, see outstandingStartPositionCalls.
    private static final Scheduler DYNAMIC_START_POSITIONS = threadPerTask("occurrent-reactor-durable-dynamic-start-position");
    // A new thread for each outcome of waitUntilStarted(), so a callback chained on it that blocks holds up no other
    // callback and no work of this model, however many block. Java 24 and later use a virtual thread, since platform
    // threads could run into the thread limit of the process. Java 21 to 23 use a platform daemon thread, since a virtual
    // thread that blocks inside synchronized keeps its carrier thread there. On boundedElastic the callbacks would take
    // the workers that release events held while paused and read the generation a save needs.
    private static final Scheduler HANDLE_OUTCOMES = threadPerTask("occurrent-reactor-durable-handle-outcome");
    // A new thread for each subscriber told that a cancel has ended, so a callback that waits for waitUntilStarted() of
    // the id doesn't hold the thread that still has to fail it, see completedApart. Virtual or platform for the reasons
    // above. On boundedElastic a caller that blocks on the cancel could hold the worker its completion is queued on.
    private static final Scheduler CANCEL_OUTCOMES = threadPerTask("occurrent-reactor-durable-cancel-outcome");

    private static Scheduler threadPerTask(String threadName) {
        Thread.Builder builder = Runtime.version().feature() >= 24 ? Thread.ofVirtual() : Thread.ofPlatform().daemon();
        ThreadFactory threads = builder.name(threadName + "-", 0).factory();
        return Schedulers.fromExecutor(task -> threads.newThread(task).start());
    }

    private final CheckpointAwareSubscriptionModel subscription;
    private final CheckpointStorage storage;
    private final ReactorDurableSubscriptionModelConfig config;
    // Set when the wrapped model manages named subscriptions of its own, which is when this model hands the
    // subscription to it instead of driving the cold primitive. Null for a model that only exposes the primitive.
    private final @Nullable SubscriptionModel delegate;
    // Only used when delegating, and only to answer subscriptionIds() for a wrapped model that cannot be asked. Every
    // reactor model that carries a subscription id in this repository is also introspectable, so this is the answer for
    // an out-of-tree one that is not.
    private final Set<String> delegatedSubscriptionIds = ConcurrentHashMap.newKeySet();
    // The call of each subscribe's dynamic start position that has not returned yet, by PositionWriter.subscribe. A
    // pause cannot stop a function that blocks and ignores interruption, so a later start of the same subscribe waits
    // for that call to return instead of asking the function again on another thread, see askOnItsOwnThread. A cancel
    // removes the entry of the subscribe it ends, and a subscribe of the id after it asks its own function at once.
    private final ConcurrentMap<Object, Sinks.Empty<Void>> startPositionCalls = new ConcurrentHashMap<>();
    // How many calls of each id's dynamic start position have not returned, counting those of a subscribe a cancel
    // ended. A call starts only while fewer than START_POSITION_CALLS_PER_ID are outstanding, so with a function that
    // blocks for good and ignores interruption an id has at most one stuck thread beside the call of the subscribe that
    // runs.
    private final ConcurrentMap<String, Integer> outstandingStartPositionCalls = new ConcurrentHashMap<>();
    // Completed once a counted call of the id returns or throws, for the starts that found none free. Set and taken
    // away while outstandingStartPositionCalls is changed for the id, see StartPositionCall.
    private final ConcurrentMap<String, Sinks.Empty<Void>> startPositionCallReturned = new ConcurrentHashMap<>();
    // Both changed under this model's monitor, which is never held while calling the storage, the wrapped model or a
    // function the caller supplies, or while disposing a subscription to the wrapped model's feed
    private final ConcurrentMap<String, InternalSubscription> runningSubscriptions = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, InternalSubscription> pausedSubscriptions = new ConcurrentHashMap<>();
    // Held while reading or changing the six maps below and the fields of a PositionDelete, and never while calling
    // the storage, the wrapped model or a function the caller supplies. A cancel retires the writer of the
    // subscription it removes, collects the writes in flight for the id and installs its delete in one step under it.
    // A write checks its writer and is tracked in one step under it too, so each write is one the delete waits for or
    // one that never starts.
    private final Object positionLock = new Object();
    // The writer of the subscription registered under each id
    private final Map<String, PositionWriter> positionWriters = new HashMap<>();
    // The writers of subscribes still reading where to start or handing the subscription over, by subscription id.
    // They are not registered yet, so a cancel marks them overtaken, which ends the subscribe at its next check.
    private final Map<String, Set<PositionWriter>> positionWritersStarting = new HashMap<>();
    // The position writes that have started and not ended yet, by subscription id, each with the checkpoint it writes
    // and its writer, in the order they started. No checkpoint for a resolveFirstCheckpointRace, which may end without
    // writing anything.
    private final Map<String, SequencedMap<Mono<Void>, WriteInFlight>> positionWritesInFlight = new HashMap<>();
    // By subscription id, what ends once the position the latest resumeSubscription(String, StartAt) resumed at is
    // stored, or once the wrapped model refused that resume, see resumeStoreFor. A store whose entry is gone or replaced
    // is superseded. Read and changed under positionLock only.
    private final Map<String, Mono<Void>> resumeStoresInFlight = new HashMap<>();
    // The latest delete of a stored position that cancelSubscription started for each id, until it has ended. A
    // subscription of the id that starts meanwhile takes it over, see takeOverPositionDelete.
    private final Map<String, PositionDelete> positionDeletes = new HashMap<>();
    // For each id, the takeovers of its deletes that have been neither given back nor kept, until the last of them is,
    // see DeleteDecision
    private final Map<String, DeleteDecision> deleteDecisions = new HashMap<>();
    // The cancels, pauses and resumes this model has decided to send the wrapped model for each id and that have not
    // ended yet. The wrapped model takes them by id, so each would reach a subscription of the id that a subscribe hands
    // it meanwhile, and such a subscribe is refused, see refusesSubscribeOf.
    private final Map<String, WrappedCallsInFlight> wrappedCallsInFlight = new HashMap<>();
    // Completes when shutdown() runs, which ends the read of a start position that a subscribe waits for
    private final Sinks.Empty<Void> shutDown = Sinks.empty();

    private volatile boolean shutdown = false;
    private volatile boolean running = true;
    // Runs on the thread that puts the state kept for a subscription started again in place in the wrapped model, once
    // it has found nothing left to put there. Exists so a test can make a call at that point, which nothing outside
    // this model can reach.
    private volatile Runnable onceNothingIsLeftToPutInPlace = () -> {
    };
    // Runs on the thread that ends the tries of a delete a cancel started, once they have ended and before the delete
    // is retired. Exists so a test can take the delete over at that point, which nothing outside this model can reach.
    private volatile Runnable beforeADeleteIsRetired = () -> {
    };
    // Runs on the thread that gives back a takeover of a delete of the id, before it takes positionLock. Exists so a test
    // can choose the order in which two takeovers are given back, which nothing outside this model can reach.
    private volatile Runnable beforeATakeOverIsGivenBack = () -> {
    };
    // Runs on the thread that hands a subscription to the wrapped model, each time it has found no call this model sent
    // the wrapped model for the id in flight and before it checks for one again. Exists so a test can send a call at
    // that point, which nothing outside this model can reach.
    private volatile Runnable onceNoWrappedCallIsInFlight = () -> {
    };
    // Runs on the thread that counts a delivery as ended, once it has found the end not counted yet and before it counts
    // it. Exists so a test can hold that thread there, which nothing outside this model can reach.
    private volatile Runnable beforeADeliveryEndIsCounted = () -> {
    };
    private final QuietPositionReportingSubscriptions.QuietPositionListener quietPositionListener = this::quietPositionSaverFor;
    private final RestartPositionStoringListener restartPositionListener = this::storeRestartPosition;
    private final ReadGates.ReadGate readGate = this::beforeReading;

    /**
     * Create a durable subscription model that stores the checkpoint after each successful call to the action.
     *
     * @param subscription The subscription model that will read events from the event store
     * @param storage      The {@link CheckpointStorage} that'll be used to persist the stream position
     */
    public ReactorDurableSubscriptionModel(CheckpointAwareSubscriptionModel subscription, CheckpointStorage storage) {
        this(subscription, storage, new ReactorDurableSubscriptionModelConfig(EveryN.everyEvent()));
    }

    /**
     * Create a durable subscription model that stores the checkpoint when the predicate defined in
     * {@link ReactorDurableSubscriptionModelConfig#persistCloudEventPositionPredicate} is fulfilled.
     *
     * @param subscription The subscription model that will read events from the event store
     * @param storage      The {@link CheckpointStorage} that'll be used to persist the stream position
     * @param config       Configures when the checkpoint is persisted
     */
    public ReactorDurableSubscriptionModel(CheckpointAwareSubscriptionModel subscription, CheckpointStorage storage,
                                           ReactorDurableSubscriptionModelConfig config) {
        this.subscription = requireNonNull(subscription, CheckpointAwareSubscriptionModel.class.getSimpleName() + " cannot be null");
        this.storage = requireNonNull(storage, CheckpointStorage.class.getSimpleName() + " cannot be null");
        this.config = requireNonNull(config, ReactorDurableSubscriptionModelConfig.class.getSimpleName() + " cannot be null");
        this.delegate = subscription instanceof SubscriptionModel subscriptionModel ? subscriptionModel : null;
        if (delegate != null && config.quietPositionSaveInterval != null) {
            QuietPositionReportingSubscriptions.findIn(delegate).ifPresent(model -> model.addQuietPositionListener(quietPositionListener));
        }
        if (delegate != null) {
            historyLossReporting().ifPresent(model -> model.addHistoryLossListener(restartPositionListener));
        }
        if (delegate instanceof ReadGates gates) {
            gates.addReadGate(readGate);
        }
    }

    // Package-private for the test that makes a call at the point the field describes. Not public, and not part of
    // this model's contract.
    void runOnceNothingIsLeftToPutInPlace(Runnable hook) {
        this.onceNothingIsLeftToPutInPlace = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that takes a delete over at the point the field describes. Not public, and not part
    // of this model's contract.
    void runBeforeADeleteIsRetired(Runnable hook) {
        this.beforeADeleteIsRetired = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that orders give-backs at the point the field describes. Not public, and not part of
    // this model's contract.
    void runBeforeATakeOverIsGivenBack(Runnable hook) {
        this.beforeATakeOverIsGivenBack = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that checks that a decided id has no decision left in deleteDecisions. Not public, and not part of this
    // model's contract.
    boolean awaitsADeleteDecision(String subscriptionId) {
        synchronized (positionLock) {
            return deleteDecisions.containsKey(subscriptionId);
        }
    }

    // Package-private for the test that sends a call at the point the field describes. Not public, and not part of
    // this model's contract.
    void runOnceNoWrappedCallIsInFlight(Runnable hook) {
        this.onceNoWrappedCallIsInFlight = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that holds a thread at the point the field describes. Not public, and not part of
    // this model's contract.
    void runBeforeADeliveryEndIsCounted(Runnable hook) {
        this.beforeADeliveryEndIsCounted = requireNonNull(hook, "hook cannot be null");
    }

    /**
     * The plain (cold) subscription-model primitive. It is a straight pass-through to the wrapped model and does
     * <em>not</em> persist the checkpoint, since position storage is keyed by subscription id and this
     * primitive has none. Use the named {@link #subscribe(String, SubscriptionFilter, StartAt, Function)} method for a
     * durable subscription.
     */
    @Override
    public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
        return subscription.subscribe(filter, startAt);
    }

    @Override
    public Mono<Checkpoint> globalCheckpoint() {
        return subscription.globalCheckpoint();
    }

    @Override
    public Mono<Checkpoint> globalCheckpointAsOfNow() {
        return subscription.globalCheckpointAsOfNow();
    }

    @Override
    public Mono<Boolean> canResumeFrom(Checkpoint checkpoint) {
        return subscription.canResumeFrom(checkpoint);
    }

    /**
     * Adds the listener to the wrapped model, which asks it about the subscriptions this model handed to it.
     *
     * @throws UnsupportedOperationException If the wrapped model doesn't implement {@link HistoryLossReportingSubscriptions}.
     */
    @Override
    public void addHistoryLossListener(HistoryLossReportingSubscriptions.HistoryLossListener listener) {
        historyLossReportingOfTheWrappedModel().addHistoryLossListener(listener);
    }

    @Override
    public void removeHistoryLossListener(HistoryLossReportingSubscriptions.HistoryLossListener listener) {
        historyLossReporting().ifPresent(model -> model.removeHistoryLossListener(listener));
    }

    /**
     * Internal, not part of the public API, see {@link ReadGates}. Adds the gate to the wrapped model when it has read
     * gates, and does nothing otherwise.
     */
    @Override
    public void addReadGate(ReadGate gate) {
        if (delegate instanceof ReadGates gates) {
            gates.addReadGate(gate);
        }
    }

    /**
     * Internal, not part of the public API, see {@link ReadGates}.
     */
    @Override
    public void removeReadGate(ReadGate gate) {
        if (delegate instanceof ReadGates gates) {
            gates.removeReadGate(gate);
        }
    }

    /**
     * Internal, not part of the public API, see {@link NativeRuns}. Answers what the wrapped model answers, and
     * {@code null} when it names no runs.
     */
    @Override
    public @Nullable NativeRun latestRun(String subscriptionId) {
        return delegate instanceof NativeRuns runs ? runs.latestRun(subscriptionId) : null;
    }

    /**
     * Internal, not part of the public API, see {@link NativeRuns#pauseRun(String, NativeRun)}. Passes the pause to the
     * wrapped model as {@link #pauseSubscription(String)} does, and pauses nothing when the wrapped model names no runs
     * or this model is starting the subscription again there, which starts a run of its own.
     */
    @Override
    public boolean pauseRun(String subscriptionId, NativeRun run) {
        if (!(delegate instanceof NativeRuns runs)) {
            return false;
        }
        final List<KeptLifecycle> passing = new ArrayList<>();
        if (keepingOrCountPassing(subscriptionId, passing) != null) {
            return false;
        }
        try {
            return runs.pauseRun(subscriptionId, run);
        } finally {
            passEnded(subscriptionId, passing);
        }
    }

    /**
     * The wrapped model's {@link HistoryLossReportingSubscriptions#subscribeFailingIfStartLost(SubscriptionFilter, StartAt)},
     * which stores no checkpoint, as {@link #subscribe(SubscriptionFilter, StartAt)} doesn't.
     *
     * @throws UnsupportedOperationException If the wrapped model doesn't implement {@link HistoryLossReportingSubscriptions}.
     */
    @Override
    public Flux<CloudEvent> subscribeFailingIfStartLost(@Nullable SubscriptionFilter filter, StartAt startAt) {
        return historyLossReportingOfTheWrappedModel().subscribeFailingIfStartLost(filter, startAt);
    }

    /**
     * The wrapped model's {@link HistoryLossReportingSubscriptions#subscribeFailingOnHistoryLoss(SubscriptionFilter, StartAt)},
     * which stores no checkpoint, as {@link #subscribe(SubscriptionFilter, StartAt)} doesn't.
     *
     * @throws UnsupportedOperationException If the wrapped model doesn't implement {@link HistoryLossReportingSubscriptions}.
     */
    @Override
    public Flux<CloudEvent> subscribeFailingOnHistoryLoss(@Nullable SubscriptionFilter filter, StartAt startAt) {
        return historyLossReportingOfTheWrappedModel().subscribeFailingOnHistoryLoss(filter, startAt);
    }

    private Optional<HistoryLossReportingSubscriptions> historyLossReporting() {
        return subscription instanceof SubscriptionModelCapability capabilities ? HistoryLossReportingSubscriptions.findIn(capabilities) : Optional.empty();
    }

    private HistoryLossReportingSubscriptions historyLossReportingOfTheWrappedModel() {
        return historyLossReporting().orElseThrow(() -> new UnsupportedOperationException(subscription.getClass().getName()
                + " doesn't implement " + HistoryLossReportingSubscriptions.class.getSimpleName()));
    }

    /**
     * Resumes a paused subscription at {@code startAt} in the wrapped model, and stores that position as the
     * subscription's checkpoint before the wrapped model resumes there, so a restart before the next event resumes
     * from it instead of from the checkpoint stored before. The wrapped model keeps the action this model gave it, so
     * the subscription stores its checkpoint after each event as before.
     * <ul>
     * <li>{@link StartAt#checkpoint(Checkpoint)} stores that checkpoint.</li>
     * <li>{@link StartAt#now()} is passed on to the wrapped model, and this model stores the position the wrapped
     * model's {@link CheckpointAwareSubscriptionModel#globalCheckpointAsOfNow()} answers for a call made before the
     * wrapped model resumes. So the stored position is no later than where the subscription resumes, and a restart
     * before the next event can deliver the events between the two again. A save that is tried again stores that same
     * position. A read that fails or answers nothing is read again, as a failed save is tried again. When
     * {@code globalCheckpointAsOfNow()} throws, nothing is resumed or stored, and this throws what it threw.</li>
     * <li>{@link StartAt#subscriptionModelDefault()} is passed on to the wrapped model as it is, and the stored
     * checkpoint stays.</li>
     * <li>A dynamic {@code StartAt} is asked once, on the calling thread, and the wrapped model resumes at its answer,
     * which is handled as above. When it answers {@code null}, nothing is stored or resumed and this throws
     * {@link IllegalArgumentException}.</li>
     * </ul>
     * The position is stored once the wrapped model has resumed the subscription, and when the wrapped model throws,
     * nothing is stored and the stored checkpoint stays. The caller's thread doesn't wait for storage. Instead the
     * wrapped model's run of the subscription reads nothing until the position is stored, when the wrapped model has
     * {@code ReadGates}, as the MongoDB subscription models do, so no event after it is delivered or saved before. The
     * position is stored with the write condition of every other checkpoint the subscription writes, once every
     * checkpoint write in flight for the id has ended, so the save of an event that the pause cut off doesn't put the
     * earlier checkpoint back over it. A save the storage refuses is handled as the refusal of an event's checkpoint
     * save is. Any other failure is logged at {@code WARN} and the save is tried
     * again after a delay that starts at 100 milliseconds and about doubles, never past 5 seconds, until it succeeds,
     * the subscription is cancelled or this model is shut down.
     * <p>
     * A later resume of the id, made while the position of an earlier one is still to be stored, supersedes it. The
     * earlier position is then not saved or tried again, unless its save had already started, and then the later
     * position is saved after it. The subscription the later resume starts reads once its own position is stored.
     * <p>
     * A subscription this model doesn't write checkpoints for, and one the wrapped model doesn't hold paused, are passed on to
     * the wrapped model as they are and nothing is stored. The wrapped model then throws for a subscription it doesn't
     * hold paused. Until the wrapped model has returned, a subscribe of the id throws
     * {@link DuplicateSubscriptionIdException}, as for {@link #resumeSubscription(String)}.
     *
     * @throws IllegalStateException         If the subscription starts again in the wrapped model or waits to be handed
     *                                       to it, as {@link #pauseSubscription(String)} describes, since that decides
     *                                       where it starts.
     * @throws UnsupportedOperationException If this model drives the subscription itself, or the wrapped model doesn't
     *                                       implement {@link RepositionableSubscriptions}.
     */
    @Override
    public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        RepositionableSubscriptions repositionable = (delegate == null ? Optional.<RepositionableSubscriptions>empty() : RepositionableSubscriptions.findIn(delegate))
                .orElseThrow(() -> new UnsupportedOperationException(subscription.getClass().getName() + " doesn't implement " + RepositionableSubscriptions.class.getSimpleName()
                        + " for subscriptions with an id"));
        final List<KeptLifecycle> passing = new ArrayList<>();
        final boolean kept;
        synchronized (positionLock) {
            kept = keeping(subscriptionId) != null;
            if (!kept) {
                countPassing(subscriptionId, passing);
                wrappedCallDecided(subscriptionId);
            }
        }
        if (kept) {
            throw new IllegalStateException("Cannot resume subscription " + subscriptionId + " at " + startAt + ", because it starts again in "
                    + subscription.getClass().getName() + " or waits to be handed to it, and that start decides where it resumes. Resume it once it has started.");
        }
        try {
            @Nullable ResumeStore store = resumeStoreFor(requireNonNull(delegate), subscriptionId, startAt);
            if (store == null) {
                return repositionable.resumeSubscription(subscriptionId, startAt);
            }
            final Subscription resumed;
            try {
                resumed = repositionable.resumeSubscription(subscriptionId, store.resumeAt());
            } catch (Throwable e) {
                // Nothing stored, since the wrapped model didn't resume the subscription at the position
                store.gate().tryEmitEmpty();
                throw e;
            }
            store.storeThenOpenTheGate().run();
            return resumed;
        } finally {
            wrappedCallEnded(subscriptionId);
            passing.forEach(this::passed);
        }
    }

    // What resumeSubscription(String, StartAt) stores for a paused subscription this model writes checkpoints for, or
    // null when the resume goes to the wrapped model as it is. That is for a subscription without a writer, one the
    // wrapped model doesn't hold paused, and the subscription-model default, which keeps the stored checkpoint. A dynamic StartAt is
    // asked once, here on the caller's thread, and its answer is what the wrapped model resumes at. The gate is
    // registered before the wrapped model is asked, so the run the resume starts reads nothing until the gate opens,
    // see beforeReading, and no event of it is delivered or saved before the position is stored.
    private @Nullable ResumeStore resumeStoreFor(SubscriptionModel delegate, String subscriptionId, StartAt startAt) {
        final @Nullable PositionWriter writer;
        synchronized (positionLock) {
            writer = positionWriters.get(subscriptionId);
        }
        if (writer == null || retiredOrOvertaken(writer) || !wrappedIsPaused(delegate, subscriptionId)) {
            return null;
        }
        @Nullable StartAt resolved = answeredStartAt(startAt);
        if (resolved == null) {
            throw new IllegalArgumentException("The StartAt passed to resume subscription " + subscriptionId + " answered null, so there is no position to resume it at");
        }
        if (resolved.isDefault()) {
            return null;
        }
        // For now, the moment is taken here, before the wrapped model resumes and takes its own, so the stored position
        // is no later than where the run the resume starts opens. What the moment answers is kept, so a retry of the
        // save stores the same position, and a failed or empty read is read again. A throw from here resumes nothing.
        Mono<Checkpoint> position = resolved instanceof StartAt.StartAtCheckpoint at ? Mono.just(storedPositionOf(at.checkpoint))
                : subscription.globalCheckpointAsOfNow().cache(__ -> Duration.ofMillis(Long.MAX_VALUE), __ -> Duration.ZERO, () -> Duration.ZERO);
        Sinks.Empty<Void> gate = Sinks.empty();
        Mono<Void> opened = gate.asMono();
        synchronized (positionLock) {
            // Replaces the gate of an earlier resume of the id, whose run is paused, so the new run waits only for its
            // own position. The earlier store is then superseded, see storeResumePosition.
            resumeStoresInFlight.put(subscriptionId, opened);
            opened.doFinally(__ -> {
                synchronized (positionLock) {
                    resumeStoresInFlight.remove(subscriptionId, opened);
                }
            }).subscribe(unused -> {
            }, __ -> {
            });
        }
        return new ResumeStore(resolved, gate, () -> storeResumePosition(subscriptionId, writer, position, resolved,
                () -> resumeStoresInFlight.get(subscriptionId) != opened)
                .doFinally(__ -> gate.tryEmitEmpty())
                .subscribe(unused -> {
                }, __ -> {
                }));
    }

    // Stores the position a resume resumed at through the subscription's own writer, so with the write condition and
    // generation of every other save it makes, once every checkpoint write in flight for the id has ended, so a save of
    // an event that the pause cut off doesn't put the earlier checkpoint back over it. A refusal is handled as for the
    // save of an event, see savePosition. Any other failure is logged at WARN and the save is tried again after a delay
    // that about doubles, until it succeeds, the writer is retired or the model is shut down, so the run the resume
    // started delivers nothing before the position is stored. A later resume of the id supersedes the store, which then
    // starts no write. That is decided under the lock that registers a write, so a write it had already started is one
    // the later store waits for. Never fails.
    private Mono<Void> storeResumePosition(String subscriptionId, PositionWriter writer, Mono<Checkpoint> position, StartAt resumedAt,
                                           BooleanSupplier superseded) {
        return position
                .switchIfEmpty(Mono.error(() -> new IllegalStateException(subscription.getClass().getName() + " answered no position for the present")))
                .flatMap(at -> writesInFlightEnded(subscriptionId)
                        .then(writePosition(subscriptionId, writer, at, () -> savePosition(subscriptionId, writer, at), Mono.empty(), true, superseded)))
                .then()
                .onErrorResume(NewerCheckpointRefusal.class, __ -> Mono.empty())
                .retryWhen(Retry.from(retries -> retries.concatMap(retry -> {
                    // Read here, since Reactor reuses the signal once this returns
                    Throwable failure = retry.failure();
                    long failedAttempts = retry.totalRetries() + 1;
                    if (shutdown || retiredOrOvertaken(writer) || isSuperseded(superseded)) {
                        return Mono.<Long>error(failure);
                    }
                    log.warn("Could not store the position subscription {} was resumed at, {}, on attempt {}. Trying again. The subscription delivers nothing until it is stored.",
                            subscriptionId, resumedAt, failedAttempts, failure);
                    return Mono.firstWithSignal(Mono.delay(retryAfter(failedAttempts)), shutDown.asMono().then(Mono.<Long>error(failure)));
                })))
                .onErrorResume(failure -> {
                    if (!shutdown && !retiredOrOvertaken(writer) && !isSuperseded(superseded)) {
                        log.error("Could not store the position subscription {} was resumed at, {}", subscriptionId, resumedAt, failure);
                    }
                    return Mono.empty();
                });
    }

    private boolean isSuperseded(BooleanSupplier superseded) {
        synchronized (positionLock) {
            return superseded.getAsBoolean();
        }
    }

    // The position a resume hands the wrapped model, the gate its run waits for, and what stores the position and then
    // opens the gate
    private record ResumeStore(StartAt resumeAt, Sinks.Empty<Void> gate, Runnable storeThenOpenTheGate) {
    }

    // What storage holds for a checkpoint a resume stores. A GoverningCheckpoint only marks the stored one for the
    // wrapped model.
    private static Checkpoint storedPositionOf(Checkpoint checkpoint) {
        return checkpoint instanceof GoverningCheckpoint governing ? governing.stored() : checkpoint;
    }

    /**
     * Answers {@link HistoryLossReportingSubscriptions} only when the wrapped model has it, and
     * {@link RepositionableSubscriptions} only when this model hands its subscriptions to a wrapped model that has it, so a
     * catch-up subscription model that wraps this model finds both where it would find them on the wrapped model. Answers
     * every other capability as any model does.
     */
    @Override
    public <T extends SubscriptionModelCapability> Optional<T> capability(Class<T> type) {
        if (type == HistoryLossReportingSubscriptions.class && historyLossReporting().isEmpty()
            || type == RepositionableSubscriptions.class && (delegate == null || !delegate.hasCapability(RepositionableSubscriptions.class))) {
            return Optional.empty();
        }
        return SubscriptionModel.super.capability(type);
    }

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
        return asSeenByCaller == this && getClass() == ReactorDurableSubscriptionModel.class;
    }

    /**
     * Internal, not part of the public API, see {@link CancellableRegistration#subscribe(String, SubscriptionFilter, StartAt, Function, BooleanSupplier)}.
     */
    // Asks cancelled where this model takes the id, under the lock its cancelSubscription(..) takes there. A cancel
    // after that ends the subscribe as any cancel of a subscribe under way does.
    @Override
    public @Nullable Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action,
                                            BooleanSupplier cancelled) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(action, "Action cannot be null");
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        requireNonNull(cancelled, "cancelled cannot be null");

        if (delegate != null) {
            // Refused here rather than left to the wrapped model, which may accept the subscribe and fail it only
            // later, a catch-up model replaying history and then failing at the handover for example. Also when the
            // call was cancelled, as a subscribe that wasn't cancelled is.
            if (shutdown) {
                throw new SubscriptionModelShutdownException();
            }
            // Before the other refusals, so a cancelled call returns null also where the id is taken. Through the helper,
            // since a shutdown can come after the shutdown check above and before cancelled answers.
            if (returnsNullAsCancelled(cancelled)) {
                return null;
            }
            // Deliberately outside this model's monitor, which no step of subscribeByDelegating takes. Reading the start
            // position waits on the checkpoint store and handing the subscription over calls the wrapped model, and
            // holding the monitor across either would let one slow subscribe block every life cycle call of every
            // other id, shutdown included.
            return subscribeByDelegating(delegate, subscriptionId, filter, startAt, action, cancelled);
        }

        // Checked before the read below, so a duplicate subscribe and one on a shut-down model do not ask the wrapped
        // model where the feed is, and checked again under the monitor where the id is taken. A cancelled call returns
        // null before both, so it takes over no delete of the id and reads nothing. A subscribe of the id made after the
        // cancel takes the id under this monitor, so this check sees that cancel whenever it sees that subscribe.
        synchronized (this) {
            if (returnsNullAsCancelled(cancelled)) {
                return null;
            }
            requireIdFreeAndNotShutDown(subscriptionId);
        }
        // Read before the subscription is put where a start, a resume, a pause, a stop, a cancel or a shutdown can find
        // it, so whichever generation starts it begins from where the feed was when it was registered, and not from
        // where the feed is once a generation gets to read. Subscribed here rather than under the monitor, which is
        // never held while calling the wrapped model. A subscribe that a duplicate, a shutdown or a cancel overtakes
        // between the check above and the one below ends these reads, see endUnreserved. On a running model storage
        // is asked first, and the wrapped model only when nothing is stored, since a stored checkpoint is where the
        // subscription starts and the read would answer nothing it uses. A delete of the id that a cancel started is
        // taken over before storage is read, and the read does not wait for that delete, see takeOverPositionDelete.
        // Both reads are of the moment of this call however late they answer, see capturePositionNow, so nothing here
        // waits for them.
        Sinks.Empty<Void> readsAbandoned = Sinks.empty();
        // StartAt.now() begins where the feed was at this call, and not where it is when a start or a resume opens it. A
        // dynamic start position reads it as of its first start, in case it answers StartAt.now().
        final @Nullable PresentRead present = startAt.isNow() ? readPresent(subscriptionId, asOfNow(subscriptionId))
                : startAt.isDynamic() ? new PresentRead(subscriptionId) : null;
        final @Nullable Mono<Checkpoint> positionNow;
        @Nullable StoredAtTheCall storedAtTheCall = null;
        TakeOver takenOverAtTheCall = TakeOver.NONE;
        if (!startAt.isDefault() && !startAt.isDynamic()) {
            positionNow = null;
        } else if (running) {
            takenOverAtTheCall = takeOverPositionDelete(subscriptionId);
            // Read before the writer of the start exists, so the generation is recorded here and handed to it
            CheckpointGeneration generationAtTheCall = new CheckpointGeneration();
            Mono<Checkpoint> read = readStoredPosition(subscriptionId, takenOverAtTheCall).contextWrite(generationAtTheCall::putIn).cache();
            storedAtTheCall = new StoredAtTheCall(read, takenOverAtTheCall, generationAtTheCall);
            positionNow = capturePositionUnlessStored(subscriptionId, read, readsAbandoned);
        } else {
            positionNow = capturePositionNow(subscriptionId, readsAbandoned, asOfNow(subscriptionId));
        }
        if (positionNow != null) {
            startReading(positionNow);
        }
        // Decided under the monitor and started after it is released, so a dynamic start position, the storage read
        // and the subscribe to the wrapped model's feed never hold up a call for another id. The id is taken before the
        // function runs, so a duplicate subscribe is refused without calling it.
        final @Nullable Reservation reservation;
        try {
            synchronized (this) {
                if (returnsNullAsCancelled(cancelled)) {
                    reservation = null;
                } else {
                    requireIdFreeAndNotShutDown(subscriptionId);
                    reservation = reserveInternalSubscription(subscriptionId, filter, new AtomicReference<>(startAt), action, positionNow, null,
                            present, null, readsAbandoned, takenOverAtTheCall == TakeOver.NONE ? List.of() : List.of(takenOverAtTheCall));
                }
            }
        } catch (RuntimeException | Error e) {
            endUnreserved(subscriptionId, readsAbandoned, present, takenOverAtTheCall, e);
            throw e;
        }
        if (reservation == null) {
            endUnreserved(subscriptionId, readsAbandoned, present, takenOverAtTheCall, cancelledBeforeItStarted(subscriptionId));
            return null;
        }
        try {
            return startReserved(reservation, storedAtTheCall);
        } catch (Throwable e) {
            // A start that throws gives the id back, so subscribing again under it is not refused as a duplicate. That
            // also gives back the takeover of this call, unless a pause, a stop(), a cancel or a shutdown moved the
            // subscription meanwhile, see releaseReservation. A dynamic start position is asked after this call
            // returned, and what it throws is handled where the start fails, see startReserved.
            releaseReservation(reservation);
            throw e;
        }
    }

    // For a subscribe that registered nothing after it started its reads. Ends the reads, the read of the present and
    // the deletes it took over, as a cancel does for a subscription it ends before it started.
    private void endUnreserved(String subscriptionId, Sinks.Empty<Void> readsAbandoned, @Nullable PresentRead present, TakeOver takenOver,
                               Throwable reason) {
        try {
            readsAbandoned.tryEmitError(reason);
            if (present != null) {
                present.end();
            }
        } finally {
            giveBackPositionDelete(subscriptionId, takenOver, null);
        }
    }

    // Whether a cancelled call returns null. On a model shut down by then it throws SubscriptionModelShutdownException
    // instead, see CancellableRegistration.
    private boolean returnsNullAsCancelled(BooleanSupplier cancelled) {
        if (!cancelled.getAsBoolean()) {
            return false;
        }
        if (shutdown) {
            throw new SubscriptionModelShutdownException();
        }
        return true;
    }

    // Called under the monitor, when this model drives the feed itself
    private void requireIdFreeAndNotShutDown(String subscriptionId) {
        if (runningSubscriptions.containsKey(subscriptionId) || pausedSubscriptions.containsKey(subscriptionId)) {
            throw new DuplicateSubscriptionIdException(subscriptionId);
        }
        if (shutdown) {
            throw new SubscriptionModelShutdownException();
        }
    }

    /**
     * Hands the subscription to the wrapped model and only adds the durable position handling on top, mirroring the
     * blocking {@code DurableSubscriptionModel}. The wrapped model keeps everything it already does for a named
     * subscription, which is what makes an unsupported filter refused and a failing action retried rather than fatal. A
     * subscription from the subscription-model default, or from a dynamic start position that answers StartAt.now(),
     * is handed over once its start position is read, after this returned, see startDelegatedOnceRead.
     * <p>
     * Returns {@code null} and registers nothing when {@code cancelled} answers {@code true} before this model takes the
     * id, see startingPositionWriter. A cancel of the id after that and before the subscription is registered here
     * ends it, and {@link Subscription#waitUntilStarted()} then fails with {@link CancellationException}.
     */
    private @Nullable Subscription subscribeByDelegating(SubscriptionModel delegate, String subscriptionId, @Nullable SubscriptionFilter filter,
                                                         StartAt startAt, Function<CloudEvent, Mono<Void>> action, BooleanSupplier cancelled) {
        // Refused at the call where this check sees the id. One it misses is refused by the wrapped model at the hand-over,
        // before the start position is recorded, see startAtTheCall.
        if (heldByTheWrappedModel(delegate, subscriptionId)) {
            // Asked again, since the cancel and a subscribe of the id made after it can both come after
            // subscribe(..) asked
            if (returnsNullAsCancelled(cancelled)) {
                return null;
            }
            throw new DuplicateSubscriptionIdException(subscriptionId);
        }
        @Nullable PositionWriter writer = startingPositionWriter(subscriptionId, cancelled);
        if (writer == null) {
            return null;
        }
        writer.takeOver = takeOverPositionDelete(subscriptionId);
        // Where the feed is at this call. The subscription-model default, and a dynamic start position that answers
        // StartAt.now(), read it at once, see startDelegatedOnceRead. Any other start position reads it only where it
        // needs it, and then as of this call however late that is.
        Moment present = asOfNow(subscriptionId);
        writer.present = present;
        if (startAt.isDynamic() && !writer.takeOver.restoringEnded) {
            return startDelegatedOnceRestored(delegate, subscriptionId, filter, startAt, action, writer, present);
        }
        boolean handedOverLater = false;
        try {
            if (mayStartDelegated(subscriptionId, writer, false)) {
                // A function asked here, so what it throws reaches the caller as it always has
                @Nullable StartAt answered = answeredStartAt(startAt);
                if (answered != null && !answered.isDefault()) {
                    readGenerationAtTheCall(subscriptionId, writer);
                }
                // A function that answers now() begins from present, which was taken before it ran, so an event
                // written while it ran is delivered
                if (answered != null && (answered.isDefault() || startAt.isDynamic() && answered.isNow())) {
                    Subscription later = startDelegatedOnceRead(delegate, subscriptionId, filter, startAt, answered, action, writer, present);
                    handedOverLater = true;
                    return later;
                }
                @Nullable Subscription delegated = handOver(delegate, subscriptionId, filter, startAt, answered, action, writer, false);
                if (delegated != null) {
                    return delegated;
                }
            }
            // A cancel of the id ended the subscribe before it was registered. That cancel's own delete goes ahead, and
            // the deletes taken over no longer count this subscribe.
            giveBackPositionDelete(subscriptionId, writer.takeOver, writer);
            return new ReactorDurableSubscription(subscriptionId, Mono.error(cancelledBeforeItStarted(subscriptionId)));
        } catch (Throwable e) {
            // A refusal, or a function of a dynamic StartAt that threw, a checked exception thrown from Kotlin too
            giveBackPositionDelete(subscriptionId, writer.takeOver, writer);
            throw e;
        } finally {
            if (!handedOverLater) {
                positionWriterNoLongerStarting(subscriptionId, writer);
            }
        }
    }

    // Throws what the wrapped model throws when asking it fails, so a subscribe that can't tell whether the id is free
    // is refused, and never handed to a wrapped model that may replace a subscription it holds under the id. Only
    // UnknownSubscriptionException from isRunning or isPaused answers false, since a wrapped model that doesn't know the
    // id may throw it instead of answering false. Asked for its ids where it lists them, since isRunning and isPaused
    // can both answer false for a subscription that a stop, a pause or a resume moves between running and paused, as
    // ReactorMongoSubscriptionModel does in two steps.
    private static boolean heldByTheWrappedModel(SubscriptionModel delegate, String subscriptionId) {
        if (delegate instanceof IntrospectableSubscriptions introspectable) {
            return introspectable.subscriptionIds().contains(subscriptionId);
        }
        try {
            return delegate.isRunning(subscriptionId) || delegate.isPaused(subscriptionId);
        } catch (UnknownSubscriptionException e) {
            return false;
        }
    }

    // The position a dynamic StartAt answers, asked again while that is a dynamic one too, or null when one opts out of
    // starting. Any other StartAt is answered as it is.
    private static @Nullable StartAt answeredStartAt(StartAt startAt) {
        StartAt answered = startAt;
        while (answered.isDynamic()) {
            @Nullable StartAt next = answered.get(new SubscriptionModelContext(ReactorDurableSubscriptionModel.class));
            if (next == null) {
                return null;
            }
            answered = next;
        }
        return answered;
    }

    // The subscription-model default reads storage, and where storage holds nothing, where the feed was at this call.
    // A dynamic StartAt that answered StartAt.now() reads only where the feed was. So the subscription is handed to the
    // wrapped model once that read answers, after this call returned, and the
    // caller's thread never waits for storage. A thread that has to deliver the read's answer itself, a Netty event
    // loop of the storage's driver for one, would otherwise wait for good. Until the hand-over, a pause, a resume, a
    // stop or a start is kept here, as in startDelegatedOnceRestored, and the wrapped model gets it once it has the
    // subscription. A refusal on the way, from the wrapped model, from recording the start position or from a read that
    // answers nothing, and a read for the subscription-model default that fails, then fail the handle and are logged
    // as an error, since there is no call left to throw from. A read for StartAt.now() that fails is read again, see
    // fromThePresent, and what globalCheckpointAsOfNow() threw at the call fails the handle.
    //
    // A duplicate found here is refused before storage is read. The checks and the start of the keeping are one step
    // under positionLock, after which a hand-over of the id that another subscribe has not marked yet is refused, see
    // keepsForAnotherWriter. One marked before that step is found in it, and one that has ended by then left the
    // subscription in the wrapped model, which is asked once the keeping is in place. A duplicate the wrapped model
    // refuses only at the hand-over has recorded nothing, since the start position is recorded once the wrapped model
    // has taken the subscribe, see startAtTheCall.
    private Subscription startDelegatedOnceRead(SubscriptionModel delegate, String subscriptionId, @Nullable SubscriptionFilter filter,
                                                StartAt startAt, StartAt resolveFrom, Function<CloudEvent, Mono<Void>> action,
                                                PositionWriter writer, Moment present) {
        KeptLifecycle kept = new KeptLifecycle();
        final @Nullable Registration refused;
        final boolean refusedAsDuplicate;
        synchronized (positionLock) {
            refused = refusedRegistration(writer);
            refusedAsDuplicate = refused == null && (refusesSubscribeOf(subscriptionId) || keepsForAnotherWriter(subscriptionId, writer)
                                                     || handsOverAnotherWriter(subscriptionId, writer));
            if (refused == null && !refusedAsDuplicate) {
                kept.keeping = true;
                writer.kept = kept;
            }
        }
        final boolean duplicate;
        try {
            duplicate = refusedAsDuplicate || refused == null && heldByTheWrappedModel(delegate, subscriptionId);
        } catch (Throwable e) {
            // Ends the keeping with what the lookup threw, so a resume made meanwhile fails with it, as one does for a
            // subscribe that fails at the hand-over. subscribeByDelegating gives back the delete taken over and the
            // writer.
            endKeptLifecycle(writer, kept, e);
            throw e;
        }
        if (duplicate) {
            // The wrapped model holds the id here as it does for a duplicate refused at the hand-over, so a pause or a
            // resume kept meanwhile reaches it, see startedLater
            final boolean keptForTheId;
            synchronized (positionLock) {
                keptForTheId = kept.keeping && kept.askedByACall;
            }
            if (keptForTheId) {
                applyKeptLifecycle(delegate, subscriptionId, writer, kept, "after refusing a subscribe of the id that it already held");
            } else {
                endKeptLifecycle(writer, kept, null);
            }
            throw new DuplicateSubscriptionIdException(subscriptionId);
        } else if (refused == Registration.SHUT_DOWN) {
            throw new SubscriptionModelShutdownException();
        } else if (refused != null) {
            giveBackPositionDelete(subscriptionId, writer.takeOver, writer);
            positionWriterNoLongerStarting(subscriptionId, writer);
            return new ReactorDurableSubscription(subscriptionId, Mono.error(cancelledBeforeItStarted(subscriptionId)));
        }
        // Each read is subscribed to before this call returns and cancelled once the hand-over has ended, for a read that
        // has not answered by then. The hand-over is subscribed to on a thread of this model's own, so not even a
        // storage that blocks while subscribing holds up the caller.
        final Mono<Subscription> handedOver;
        if (resolveFrom.isNow()) {
            // Keeps the moment rather than one answer of it, so a read that fails is read again, see fromThePresent
            PresentRead presentRead = readPresent(subscriptionId, present);
            handedOver = fromThePresent(subscriptionId, writer, presentRead, resolveFrom)
                    .flatMap(from -> handOverOnceResolved(delegate, subscriptionId, filter, startAt, from, action, writer, present.read()))
                    .subscribeOn(Schedulers.boundedElastic())
                    .doFinally(__ -> presentRead.end());
        } else {
            // Asked whether storage holds a checkpoint or not, since that is known only once storage answers
            CompletableFuture<Checkpoint> presentAtTheCall = present.readAhead().toFuture();
            handedOver = handOverOnceResolved(delegate, subscriptionId, filter, startAt, resolveFrom, action, writer,
                            present.readThrough(Mono.fromFuture(presentAtTheCall, true)))
                    .subscribeOn(Schedulers.boundedElastic())
                    .doFinally(__ -> presentAtTheCall.cancel(false));
        }
        String from = resolveFrom.isNow() ? "from where the feed was at the call" : "from the subscription-model default";
        return startedLater(delegate, subscriptionId, writer, kept, handedOver, from + ", over the wrapped model " + subscription.getClass().getName());
    }

    // Hands the subscription over from resolveFrom, once the read of the subscription-model default has answered where
    // resolveFrom is or answers that, and fails with CancellationException when a cancel of the id ended the subscribe
    // first. A null resolveFrom means a dynamic StartAt opted out of starting, see handOver. The hand-over runs on a
    // thread of this model's own, since the read answers on a thread of the storage or of the wrapped model, which
    // calling the wrapped model must not hold up. A cancel that comes once the writer is registered as starting and
    // before registerDelegated ends the subscribe, wherever it is by then, since starting it anyway would run the
    // action after that cancel completed. Each check for a duplicate here runs once no call this model sent the
    // wrapped model for the id is in flight, see onceNoWrappedCallInFlight, so a cancel there that this model started
    // itself, to clean up after an earlier subscription of the id, does not refuse a subscribe that the check at the
    // call let through.
    //
    // A WARN is logged each time another STILL_WAITING_FOR_A_POSITION_READ_EVERY has passed since this was subscribed
    // to, right before the first check for such a call, when the hand-over waits for such a call at that moment. Both
    // checks share that one count, which goes on while the read in between runs, so a wait at either check shorter
    // than that period is still logged when the moment falls in it, and a call decided each time the one before it has
    // ended doesn't start the count again.
    private Mono<Subscription> handOverOnceResolved(SubscriptionModel delegate, String subscriptionId, @Nullable SubscriptionFilter filter,
                                                    StartAt startAt, @Nullable StartAt resolveFrom, Function<CloudEvent, Mono<Void>> action,
                                                    PositionWriter writer, Mono<Checkpoint> present) {
        return Mono.defer(() -> {
            AtomicBoolean waiting = new AtomicBoolean();
            Disposable warnings = Flux.interval(STILL_WAITING_FOR_A_POSITION_READ_EVERY, STILL_WAITING_FOR_A_POSITION_READ_EVERY)
                    .filter(__ -> waiting.get())
                    .subscribe(tick -> log.warn("Subscription {} is still waiting for a call this model made to the wrapped model {} for the id to end, {} seconds after it first checked for such a call. It is handed to that model once that call has ended.",
                            subscriptionId, subscription.getClass().getName(), (tick + 1) * STILL_WAITING_FOR_A_POSITION_READ_EVERY.toSeconds()));
            return onceNoWrappedCallInFlight(subscriptionId, writer, waiting, Mono.defer(() -> {
                        if (!mayStartDelegated(subscriptionId, writer, true)) {
                            return Mono.<Optional<StartAt>>error(cancelledBeforeItStarted(subscriptionId));
                        }
                        @Nullable StartAt answered = resolveFrom == null ? null : answeredStartAt(resolveFrom);
                        if (answered != null && answered.isDefault()) {
                            return readStartPosition(subscriptionId, answered, writer, present).map(Optional::of);
                        }
                        if (answered != null) {
                            readGenerationAtTheCall(subscriptionId, writer);
                        }
                        return Mono.just(Optional.ofNullable(answered));
                    }))
                    .publishOn(Schedulers.boundedElastic())
                    .flatMap(resolved -> onceNoWrappedCallInFlight(subscriptionId, writer, waiting, Mono.defer(() -> {
                        try {
                            @Nullable Subscription delegated = handOver(delegate, subscriptionId, filter, startAt, resolved.orElse(null), action, writer, true);
                            return delegated == null
                                    ? Mono.<Subscription>error(cancelledBeforeItStarted(subscriptionId))
                                    : Mono.just(delegated);
                        } catch (RuntimeException | Error e) {
                            return Mono.error(e);
                        }
                    })))
                    .doFinally(__ -> warnings.dispose());
        });
    }

    // step, once no call this model sent the wrapped model for the id is in flight, on a thread of this model's own,
    // since that call can end on the thread of a caller. A call decided after that and before the check in step fails
    // step with WrappedCallStillInFlight, and step runs again once that call has ended too. A cancel of the id that
    // overtakes the subscribe, and a shutdown, end the wait. Each call decided ends once its call to the wrapped model
    // has, and none of them waits for the subscribe, see wrappedCallDecided. One the wrapped model never answers holds
    // the subscribe up. waiting is true while the subscribe waits for such a call and false while step runs. Only the
    // thread that runs step sets it to false, so the thread that ended the call, which can still be running when step
    // has failed and the wait has started again, never marks that new wait as ended.
    private <T> Mono<T> onceNoWrappedCallInFlight(String subscriptionId, PositionWriter writer, AtomicBoolean waiting, Mono<T> step) {
        Mono<Void> noneInFlight = Mono.defer(() -> {
            waiting.set(true);
            return noWrappedCallInFlight(subscriptionId);
        });
        return untilEnded(writer, noneInFlight)
                .publishOn(Schedulers.boundedElastic())
                .then(Mono.defer(() -> {
                    waiting.set(false);
                    onceNoWrappedCallIsInFlight.run();
                    return step;
                }))
                .onErrorResume(WrappedCallStillInFlight.class, __ -> onceNoWrappedCallInFlight(subscriptionId, writer, waiting, step));
    }

    // The handle of a subscription that handedOver hands to the wrapped model once the call has returned. A failure on the
    // way fails the handle, is logged as an error unless a cancel or a shutdown ended the subscribe, ends the keeping
    // and lets the deletes taken over go ahead. why finishes the sentence of that error.
    //
    // A pause or a resume is kept for a subscribe that waits to be handed over only while no writer is registered under
    // the id, see keeping, and no other subscribe of the id is handed over while it is kept, see keepsForAnotherWriter.
    // So when that subscribe is refused as a duplicate at the hand-over, the wrapped model holds a subscription of the
    // id that this model does not have registered, made on the wrapped model directly, for example, or left there
    // by a cancel there that failed. The pause or the resume was asked for the id, so the wrapped model gets it, on the
    // thread the refusal arrives on, which is one of this model's own, see handOverOnceResolved. The keeping ends only
    // once it has, so a call made meanwhile is kept too and no subscribe of the id is handed over in between. A state
    // kept only for a stop or a start is left alone, since those reached the wrapped model themselves.
    private Subscription startedLater(SubscriptionModel delegate, String subscriptionId, PositionWriter writer, KeptLifecycle kept,
                                      Mono<Subscription> handedOver, String why) {
        Mono<Subscription> started = handedOver
                .doOnError(failure -> {
                    if (!(failure instanceof CancellationException) && !(failure instanceof SubscriptionModelShutdownException)) {
                        log.error("Subscription {} could not be started {}", subscriptionId, why, failure);
                    }
                    final boolean keptForTheId;
                    synchronized (positionLock) {
                        keptForTheId = kept.keeping && kept.askedByACall;
                    }
                    // Given back whatever the wrapped model throws, so no cancel of the id waits for this subscribe
                    try {
                        if (failure instanceof DuplicateSubscriptionIdException && keptForTheId) {
                            applyKeptLifecycle(delegate, subscriptionId, writer, kept, "after refusing a subscribe of the id that it already held");
                        } else {
                            endKeptLifecycle(writer, kept, failure);
                        }
                    } finally {
                        giveBackPositionDelete(subscriptionId, writer.takeOver, writer);
                    }
                })
                .doFinally(__ -> positionWriterNoLongerStarting(subscriptionId, writer))
                .cache();
        started.subscribe(unused -> {
        }, failure -> {
        });
        return new ReactorDurableSubscription(subscriptionId, untilStartedOrShutDown(started.flatMap(Subscription::waitUntilStarted)));
    }

    // Answers false when a cancel of the id came first, and throws for a shutdown that came first. Also throws for a
    // registered subscription of the id that still keeps a state, as one this model starts again in the wrapped model
    // does and one that waited does until that state is in place there, for a cancel, a pause or a resume this model
    // sent there for the id that hasn't ended, and for another subscription of the id that waits to be handed over. A
    // subscribe that doesn't wait calls it before the function of a dynamic start position, so a cancel or a shutdown
    // that came first keeps the function from running. One that waits calls it once the function has answered, before
    // the hand-over. handOver checks the same again under positionLock. With waitsOutWrappedCalls, a call this model
    // sent the wrapped model for the id that is in flight throws WrappedCallStillInFlight instead, see
    // onceNoWrappedCallInFlight.
    private boolean mayStartDelegated(String subscriptionId, PositionWriter writer, boolean waitsOutWrappedCalls) {
        @Nullable Registration refusedFirst = refusedRegistrationNow(writer);
        if (refusedFirst == Registration.SHUT_DOWN) {
            throw new SubscriptionModelShutdownException();
        } else if (refusedFirst != null) {
            return false;
        }
        // Checked here as well as in handOver, so a duplicate is refused before storage is read for it
        final boolean refusedAsDuplicateFirst;
        final boolean callInFlight;
        synchronized (positionLock) {
            refusedAsDuplicateFirst = refusesSubscribeOf(subscriptionId, waitsOutWrappedCalls) || keepsForAnotherWriter(subscriptionId, writer);
            callInFlight = waitsOutWrappedCalls && wrappedCallsInFlight.containsKey(subscriptionId);
        }
        if (refusedAsDuplicateFirst) {
            throw new DuplicateSubscriptionIdException(subscriptionId);
        } else if (callInFlight) {
            throw new WrappedCallStillInFlight();
        }
        return true;
    }

    // A dynamic StartAt can read storage to choose where to start, as replayThenResume does, and a try of a delete
    // taken over can have removed the stored checkpoint without the write back having reached storage yet. Storage then
    // answers nothing, and the function picks a start that can be later than that checkpoint. So the function is asked
    // once storage holds again what each try of the deletes taken over read, see TakeOver.restoredInStorage. That is
    // after this call returned, on a thread of this model's own, and the subscription is handed over there too. A
    // failure on the way, of the function, of reading the start position or of the wrapped model, then fails the
    // handle and is logged as an error, since there is no call left to throw from. The function answering StartAt.now(),
    // itself or through another dynamic StartAt, begins where the feed was at this call, see fromThePresent, and the
    // model default records that moment when storage holds nothing. A cancel of the id or a shutdown ends the wait, and
    // the function is not asked then. Either also ends the read of where the feed was at this call, and its warnings,
    // while it waits for that read.
    private Subscription startDelegatedOnceRestored(SubscriptionModel delegate, String subscriptionId, @Nullable SubscriptionFilter filter,
                                                    StartAt startAt, Function<CloudEvent, Mono<Void>> action, PositionWriter writer,
                                                    Moment present) {
        // The wrapped model doesn't know the id until handOver, so a pause, a resume, a stop or a start until then is
        // kept here, and handOver puts it in place there. The checks of mayStartDelegated and holdsAnotherWriter and the
        // start of the keeping are one step under positionLock. A call for the id then finds the id unknown, a subscribe
        // of it refused, or the keeping in place, and never comes between the checks and the keeping.
        KeptLifecycle kept = new KeptLifecycle();
        final @Nullable Registration refused;
        final boolean refusedAsDuplicate;
        synchronized (positionLock) {
            refused = refusedRegistration(writer);
            refusedAsDuplicate = refused == null && (refusesSubscribeOf(subscriptionId) || holdsAnotherWriter(subscriptionId, writer));
            if (refused == null && !refusedAsDuplicate) {
                kept.keeping = true;
                writer.kept = kept;
            }
        }
        if (refused != null || refusedAsDuplicate) {
            giveBackPositionDelete(subscriptionId, writer.takeOver, writer);
            positionWriterNoLongerStarting(subscriptionId, writer);
            if (refusedAsDuplicate) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            } else if (refused == Registration.SHUT_DOWN) {
                throw new SubscriptionModelShutdownException();
            }
            return new ReactorDurableSubscription(subscriptionId, Mono.error(cancelledBeforeItStarted(subscriptionId)));
        }
        PresentRead presentRead = new PresentRead(subscriptionId);
        presentRead.readAsOf(present);
        Mono<Subscription> handedOver = Mono.firstWithSignal(writer.takeOver.restoredInStorage, writer.overtaken.asMono(),
                        shutDown.asMono().then(Mono.<Void>error(SubscriptionModelShutdownException::new)))
                .publishOn(Schedulers.boundedElastic())
                .then(Mono.defer(() -> {
                    try {
                        return Mono.justOrEmpty(startAt.get(new SubscriptionModelContext(ReactorDurableSubscriptionModel.class)));
                    } catch (RuntimeException | Error e) {
                        return Mono.error(e);
                    }
                }))
                .flatMap(answered -> answered.isNow() ? fromThePresent(subscriptionId, writer, presentRead, answered) : Mono.just(answered))
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty())
                // An empty answer opts out of starting, and the wrapped model gets startAt as it is, see handOver
                .flatMap(answered -> handOverOnceResolved(delegate, subscriptionId, filter, startAt, answered.orElse(null), action, writer, present.read()))
                .doFinally(__ -> presentRead.end());
        return startedLater(delegate, subscriptionId, writer, kept, handedOver, "once the checkpoint a cancel of it deleted was written back");
    }

    // Hands the subscription to the wrapped model from startAtToUse, unless a cancel or a shutdown came first. With
    // waitsOutWrappedCalls, a call this model sent the wrapped model for the id that is in flight throws
    // WrappedCallStillInFlight rather than refusing the subscribe, see onceNoWrappedCallInFlight.
    private @Nullable Subscription handOver(SubscriptionModel delegate, String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt,
                                            @Nullable StartAt startAtToUse, Function<CloudEvent, Mono<Void>> action, PositionWriter writer,
                                            boolean waitsOutWrappedCalls) {
        // Marked under the lock that a cancel of the id and a shutdown retire under, and released before the wrapped
        // model is called. A cancel or a shutdown that comes after this finds the hand-over, and the subscription the
        // wrapped model makes is cancelled there again below. Neither of them waits for the wrapped model to take the
        // subscribe. The shutdown flag is set before the shutdown takes the lock, and read here last.
        @Nullable Mono<Optional<Checkpoint>> settled = startAtToUse == null ? null : writer.settled;
        @Nullable Registration refused;
        final boolean refusedAsDuplicate;
        // The state kept since startDelegatedOnceRestored, if any. Otherwise set in the same step as the mark when
        // settled is, so a pause, a resume, a stop or a start that passes to the wrapped model from here on is counted,
        // and a start again reads the state of the wrapped model only once it has returned.
        final @Nullable KeptLifecycle kept;
        final boolean callInFlight;
        synchronized (positionLock) {
            refused = refusedRegistration(writer);
            refusedAsDuplicate = refused == null && (refusesSubscribeOf(subscriptionId, waitsOutWrappedCalls) || keepsForAnotherWriter(subscriptionId, writer));
            callInFlight = refused == null && !refusedAsDuplicate && waitsOutWrappedCalls && wrappedCallsInFlight.containsKey(subscriptionId);
            if (refused == null && !refusedAsDuplicate && !callInFlight) {
                writer.handingOver = Sinks.empty();
                if (writer.kept == null && settled != null) {
                    writer.kept = new KeptLifecycle();
                }
            }
            kept = writer.kept;
        }
        if (refusedAsDuplicate) {
            throw new DuplicateSubscriptionIdException(subscriptionId);
        } else if (callInFlight) {
            throw new WrappedCallStillInFlight();
        }
        if (refused == Registration.SHUT_DOWN) {
            throw new SubscriptionModelShutdownException();
        } else if (refused != null) {
            return null;
        }
        writer.handedOverWith = new HandedOver(filter, action);
        // Never runs once the writer is retired or a cancel overtook it, so a subscription the wrapped model keeps
        // after the cancel below failed delivers nothing to the caller's action
        Function<CloudEvent, Mono<Void>> liveAction = actionWhileLive(writer, action);
        Function<CloudEvent, Mono<Void>> delivering = kept == null ? liveAction : heldWhilePaused(kept, liveAction);
        final Subscription delegated;
        try {
            // A null startAtToUse means a dynamic StartAt opted out of starting, so the wrapped model gets the
            // original position and an action that saves no position, and this model stays out of the way, exactly as
            // the blocking twin does.
            delegated = startAtToUse == null
                    ? delegate.subscribe(subscriptionId, filter, startAt, delivering)
                    : delegate.subscribe(subscriptionId, filter, startAtToUse, settledThen(settled, persistingAction(subscriptionId, writer, delivering)));
        } catch (Throwable e) {
            handedOver(writer, Mono.empty());
            throw e;
        }
        Registration registration = registerDelegated(subscriptionId, writer);
        if (registration == Registration.REGISTERED) {
            handedOver(writer, Mono.empty());
            if (settled == null) {
                keepTakeOvers(writer);
            }
            if (kept == null) {
                return delegated;
            } else if (settled == null) {
                applyKeptLifecycle(delegate, subscriptionId, writer, kept, "after handing it over");
                return delegated;
            }
            Mono<Subscription> running = settled
                    .flatMap(startAgainFrom -> {
                        if (startAgainFrom.isEmpty()) {
                            return putKeptInPlace(delegate, subscriptionId, writer, kept).thenReturn(delegated);
                        }
                        return startAgainInWrappedModel(delegate, subscriptionId, filter, startAgainFrom.get(), liveAction, writer, kept);
                    })
                    // On a thread of this model's own, since endUnsettled cancels in the wrapped model there. The thread
                    // a failure arrives on can belong to the storage or to the wrapped model, and a Reactor operator
                    // there can interrupt it when it disposes a task it scheduled. Deferred, since publishOn over a
                    // Mono.error becomes subscribeOn of a callable that throws, and disposing that task interrupts the
                    // thread endUnsettled then runs on.
                    .onErrorResume(failure -> Mono.defer(() -> Mono.<Subscription>error(failure)).publishOn(Schedulers.boundedElastic()))
                    .cache();
            running.subscribe(unused -> {
            }, failure -> endUnsettled(delegate, subscriptionId, writer, failure), () -> keepTakeOvers(writer));
            return new ReactorDurableSubscription(subscriptionId, untilStartedOrShutDown(running.flatMap(Subscription::waitUntilStarted)));
        }
        // A cancel or a shutdown came while the wrapped model took the subscribe, and may have reached that model
        // before the subscribe did, so the subscription it made is cancelled there now, unless a later subscribe of the
        // id has one there by then. registerDelegated retired its writer, so it saves no position meanwhile, and the
        // cancel that came completes only after this, or fails with what failed it.
        handedOver(writer, cancelUnlessHandedOverAgain(delegate, subscriptionId, writer));
        if (registration == Registration.SHUT_DOWN) {
            throw new SubscriptionModelShutdownException();
        }
        return null;
    }

    // The action, once settled has ended, see startAtTheCall. The action skips an event when settled failed, and when
    // the subscription starts again from an earlier position, which delivers that event again.
    private static Function<CloudEvent, Mono<Void>> settledThen(@Nullable Mono<Optional<Checkpoint>> settled, Function<CloudEvent, Mono<Void>> action) {
        if (settled == null) {
            return action;
        }
        return cloudEvent -> settled.map(Optional::isEmpty)
                .onErrorReturn(false)
                .flatMap(goesOn -> goesOn ? action.apply(cloudEvent) : Mono.empty());
    }

    // Cancels the subscription in the wrapped model, once it was handed a later position than the one recorded for it,
    // and subscribes it there again from the recorded one, so it delivers the events between the two. The first
    // subscription's action skipped every event, see settledThen. Marked as a hand-over before the wrapped model is
    // asked, as in handOver, so a cancel or a shutdown that comes meanwhile waits for it, and the subscription the
    // wrapped model makes then is cancelled there again. Subscribes on a thread that may block, since the storage call
    // this runs after can answer on one that may not.
    //
    // From the mark on, the state a pause, a resume, a stop or a start asks for is kept here instead of reaching the
    // wrapped model, see passOrKeep, and applyKeptLifecycle puts it in place once the subscription is there again.
    private Mono<Subscription> startAgainInWrappedModel(SubscriptionModel delegate, String subscriptionId, @Nullable SubscriptionFilter filter,
                                                        Checkpoint from, Function<CloudEvent, Mono<Void>> liveAction, PositionWriter writer,
                                                        KeptLifecycle kept) {
        // A failure goes out as an error, not a throw, and from a source that is not a callable. subscribeOn and
        // publishOn of a callable source, Mono.fromCallable and Mono.error among them, dispose a task that throws from
        // the thread that scheduled it, which interrupts the thread the failure goes on from.
        Mono<Subscription> subscribedAgain = Mono.defer(() -> {
            try {
                return Mono.just(subscribeAgain(delegate, subscriptionId, filter, from, liveAction, writer, kept));
            } catch (RuntimeException | Error e) {
                return Mono.error(e);
            }
        });
        return Mono.defer(() -> {
                    final List<Mono<Void>> first = new ArrayList<>();
                    synchronized (positionLock) {
                        if (writer.retired) {
                            return Mono.error(endedBeforeItStarted(writer, subscriptionId));
                        }
                        writer.handingOver = Sinks.empty();
                        kept.keeping = true;
                        if (kept.passing > 0) {
                            kept.passed = Sinks.empty();
                            first.add(kept.passed.asMono());
                        }
                        // A subscribe of the id that handOver marked before this, which the wrapped model refuses as a
                        // duplicate while it still holds the subscription. handOver refuses those that come after.
                        for (PositionWriter starting : positionWritersStarting.getOrDefault(subscriptionId, Set.of())) {
                            Sinks.@Nullable Empty<Void> handingOver = starting.handingOver;
                            if (starting != writer && handingOver != null) {
                                first.add(handingOver.asMono().onErrorResume(__ -> Mono.empty()));
                            }
                        }
                    }
                    return Mono.when(first);
                })
                // What the wait above waits for ends on the thread of a caller, which the calls below must not run on
                .publishOn(Schedulers.boundedElastic())
                .then(Mono.fromRunnable(() -> keepWrappedLifecycle(delegate, subscriptionId, kept)))
                // The wrapped model cancels by id, so this would end a subscription that a subscribe made after a cancel
                // of the id has there. A subscribe of the id is refused from the check below until this cancel ends, see
                // wrappedCallDecided.
                .then(Mono.defer(() -> {
                    synchronized (positionLock) {
                        if (writer.retired) {
                            return Mono.error(endedBeforeItStarted(writer, subscriptionId));
                        }
                        wrappedCallDecided(subscriptionId);
                    }
                    return endsWithTheCall(subscriptionId, Mono.defer(() -> delegate.cancelSubscription(subscriptionId)));
                }))
                .then(subscribedAgain.subscribeOn(Schedulers.boundedElastic()))
                .flatMap(again -> Mono.fromRunnable(() -> applyKeptLifecycle(delegate, subscriptionId, writer, kept, "after starting it there again")).thenReturn(again))
                // A no-op once the hand-over has ended, and ends it when the wrapped model's cancel failed
                .doOnError(__ -> handedOver(writer, Mono.empty()));
    }

    // The second subscribe of startAgainInWrappedModel, once the wrapped model's cancel has ended
    private Subscription subscribeAgain(SubscriptionModel delegate, String subscriptionId, @Nullable SubscriptionFilter filter, Checkpoint from,
                                        Function<CloudEvent, Mono<Void>> liveAction, PositionWriter writer, KeptLifecycle kept) {
        // A cancel of the id that came since the wrapped model's cancel has made that model cancel too, and a
        // subscribe of the id made after it can have a subscription there, which a wrapped model that lets a
        // subscribe replace another would end
        requireNotRetired(writer, subscriptionId);
        final Subscription again;
        try {
            again = delegate.subscribe(subscriptionId, filter, StartAt.checkpoint(from),
                    persistingAction(subscriptionId, writer, heldWhilePaused(kept, liveAction)));
        } catch (Throwable e) {
            handedOver(writer, Mono.empty());
            throw e;
        }
        final @Nullable RuntimeException retired;
        synchronized (positionLock) {
            retired = writer.retired ? endedBeforeItStarted(writer, subscriptionId) : null;
        }
        // A cancel that came meanwhile can have reached the wrapped model before this subscribe did, so the
        // subscription is cancelled there again, unless a subscribe of the id made after that cancel has one there
        handedOver(writer, retired != null ? cancelUnlessHandedOverAgain(delegate, subscriptionId, writer) : Mono.empty());
        if (retired != null) {
            throw retired;
        }
        return again;
    }

    // A cancel, a shutdown, or a subscribe the wrapped model let replace this subscription, while the start again
    // waited
    private void requireNotRetired(PositionWriter writer, String subscriptionId) {
        synchronized (positionLock) {
            if (writer.retired) {
                throw endedBeforeItStarted(writer, subscriptionId);
            }
        }
    }

    // The state the wrapped model has for the subscription before it is cancelled there, unless a call asked for one
    // since the mark in startAgainInWrappedModel
    private void keepWrappedLifecycle(SubscriptionModel delegate, String subscriptionId, KeptLifecycle kept) {
        boolean paused = wrappedIsPaused(delegate, subscriptionId);
        synchronized (positionLock) {
            if (kept.paused == null) {
                kept.ask(paused);
            }
        }
    }

    // Pauses or resumes the subscription in the wrapped model until it has the state last asked for, then lets the calls
    // pass to it again. Gives up at a cancel or a shutdown of the id, and at a call the wrapped model refuses, unless a
    // call asked again since. The keeping ends in the step that finds nothing left to do, so a call made before that
    // step is kept and done here, and one made after it passes to the wrapped model. when finishes the sentence of the
    // WARN logged when it gives up at a refusal.
    private void applyKeptLifecycle(SubscriptionModel delegate, String subscriptionId, PositionWriter writer, KeptLifecycle kept, String when) {
        boolean wrappedPaused = wrappedIsPaused(delegate, subscriptionId);
        @Nullable RuntimeException refusal = null;
        long refusedAsk = -1;
        final Sinks.Empty<Void> unpaused;
        final boolean gaveUp;
        while (true) {
            final boolean pause;
            final long ask;
            synchronized (positionLock) {
                // With nothing asked for, the wrapped model stays as it is
                pause = kept.paused != null ? kept.paused : wrappedPaused;
                ask = kept.asks;
                // A subscribe that waits to be handed over is overtaken by a cancel of the id rather than retired
                boolean ended = writer.retired || writer.overtakenByCancel;
                if (ended || pause == wrappedPaused || ask == refusedAsk) {
                    gaveUp = !ended && pause != wrappedPaused;
                    unpaused = stopKeeping(writer, kept);
                    break;
                }
                // The wrapped model pauses and resumes by id, so after a cancel of the id from here on this call would
                // reach a subscription that a later subscribe of the id has there
                wrappedCallDecided(subscriptionId);
            }
            try {
                if (pause) {
                    delegate.pauseSubscription(subscriptionId);
                } else {
                    delegate.resumeSubscription(subscriptionId);
                }
                wrappedPaused = pause;
            } catch (RuntimeException e) {
                // A stop or a start of the wrapped model can have done it first
                wrappedPaused = wrappedIsPaused(delegate, subscriptionId);
                if (wrappedPaused != pause) {
                    refusal = e;
                    refusedAsk = ask;
                }
            } finally {
                wrappedCallEnded(subscriptionId);
            }
        }
        onceNothingIsLeftToPutInPlace.run();
        if (gaveUp) {
            log.warn("Could not {} subscription {} in the wrapped model {} {}, so it stays {}", wrappedPaused ? "resume" : "pause",
                    subscriptionId, subscription.getClass().getName(), when, wrappedPaused ? "paused" : "running", refusal);
        }
        keepingStopped(unpaused, kept, null);
    }

    // Puts the state kept since before the hand-over in place in the wrapped model, on a thread of this model's own,
    // since settled can end on a thread of the storage. With nothing kept, it only ends the keeping.
    private Mono<Void> putKeptInPlace(SubscriptionModel delegate, String subscriptionId, PositionWriter writer, KeptLifecycle kept) {
        final boolean keeping;
        synchronized (positionLock) {
            keeping = kept.keeping;
        }
        if (!keeping) {
            endKeptLifecycle(writer, kept, null);
            return Mono.empty();
        }
        return Mono.defer(() -> {
            applyKeptLifecycle(delegate, subscriptionId, writer, kept, "after handing it over");
            return Mono.<Void>empty();
        }).subscribeOn(Schedulers.boundedElastic());
    }

    // Ends the keeping of the state asked for, so the calls pass to the wrapped model again, and lets an action held by
    // heldWhilePaused go on. A failure is what ended the start again, which the handle of a resume made meanwhile ends
    // with.
    private void endKeptLifecycle(PositionWriter writer, KeptLifecycle kept, @Nullable Throwable failure) {
        final Sinks.Empty<Void> unpaused;
        synchronized (positionLock) {
            unpaused = stopKeeping(writer, kept);
        }
        keepingStopped(unpaused, kept, failure);
    }

    // Called under positionLock. Answers what lets an action held by heldWhilePaused go on, which keepingStopped emits
    // once the lock is released.
    private static Sinks.Empty<Void> stopKeeping(PositionWriter writer, KeptLifecycle kept) {
        kept.keeping = false;
        if (writer.kept == kept) {
            writer.kept = null;
        }
        return kept.unpaused;
    }

    private static void keepingStopped(Sinks.Empty<Void> unpaused, KeptLifecycle kept, @Nullable Throwable failure) {
        unpaused.tryEmitEmpty();
        if (failure == null) {
            kept.applied.tryEmitEmpty();
        } else {
            kept.applied.tryEmitError(failure);
        }
    }

    // A wrapped model that does not know the id, which it does not between the cancel and the subscribe in
    // startAgainInWrappedModel, may throw instead of answering false
    private static boolean wrappedIsPaused(SubscriptionModel delegate, String subscriptionId) {
        try {
            return delegate.isPaused(subscriptionId);
        } catch (RuntimeException e) {
            return false;
        }
    }

    // Whether the wrapped model has the subscription paused, or for one that waits to be handed over, whether it would
    // register it paused, which it does while it is stopped, as ReactorMongoSubscriptionModel and this model do
    private static boolean pausedOnceHeld(SubscriptionModel delegate, String subscriptionId) {
        try {
            return delegate.isPaused(subscriptionId) || !delegate.isRunning(subscriptionId) && !delegate.isRunning();
        } catch (RuntimeException e) {
            return false;
        }
    }

    // The caller's action, held while the state kept is paused, since a skipped event would get its position written
    // as handled. A pause in the wrapped model ends the held action and delivers that event again after the resume.
    // Goes on off the thread that resumed it.
    private Function<CloudEvent, Mono<Void>> heldWhilePaused(KeptLifecycle kept, Function<CloudEvent, Mono<Void>> action) {
        return cloudEvent -> Mono.defer(() -> {
            final Sinks.@Nullable Empty<Void> unpaused;
            synchronized (positionLock) {
                unpaused = kept.keeping && Boolean.TRUE.equals(kept.paused) ? kept.unpaused : null;
            }
            return unpaused == null
                    ? action.apply(cloudEvent)
                    : unpaused.asMono().publishOn(Schedulers.boundedElastic()).then(Mono.defer(() -> heldWhilePaused(kept, action).apply(cloudEvent)));
        });
    }

    // Ends a subscription handed to the wrapped model whose start position could not be recorded, or that could not
    // start again from the one recorded, as a subscribe refused for that reason would have ended, unless a cancel, a
    // shutdown or a subscribe of the id came first. The subscription is cancelled in the wrapped model, see
    // cancelUnlessHandedOverAgain, and the delete it took over goes ahead unless it recorded its start position, see
    // giveBackPositionDelete.
    private void endUnsettled(SubscriptionModel delegate, String subscriptionId, PositionWriter writer, Throwable failure) {
        final boolean registered;
        final @Nullable KeptLifecycle kept;
        synchronized (positionLock) {
            writer.retired = true;
            registered = positionWriters.remove(subscriptionId, writer);
            if (registered) {
                delegatedSubscriptionIds.remove(subscriptionId);
            }
            kept = writer.kept;
        }
        if (kept != null) {
            endKeptLifecycle(writer, kept, failure);
        }
        if (registered) {
            log.error("Subscription {} was cancelled in the wrapped model {}, since it could not start from a start position recorded for it", subscriptionId,
                    subscription.getClass().getName(), failure);
            cancelUnlessHandedOverAgain(delegate, subscriptionId, writer);
        }
        if (!wrotePosition(writer)) {
            giveBackPositionDelete(subscriptionId, writer.takeOver, writer);
        }
    }

    // Cancels the subscription of the id in the wrapped model, which only cancels by id, unless a later subscribe of the
    // id has registered one there by then, which that cancel would end instead. Waits for a hand-over of the id under
    // way first, since it can still register one, unless a cancel or a shutdown has ended it, since it then registers
    // nothing and two of those would otherwise wait for each other. A subscribe that only starts its hand-over after
    // the check is refused until the cancel ends, see wrappedCallDecided. Called once, and as soon as it is called, like
    // cancelInWrappedModel.
    private Mono<Void> cancelUnlessHandedOverAgain(SubscriptionModel delegate, String subscriptionId, PositionWriter ended) {
        final List<Mono<Void>> underWay = new ArrayList<>();
        final boolean handedOverAgain;
        synchronized (positionLock) {
            handedOverAgain = positionWriters.containsKey(subscriptionId);
            for (PositionWriter starting : positionWritersStarting.getOrDefault(subscriptionId, Set.of())) {
                Sinks.@Nullable Empty<Void> handingOver = starting.handingOver;
                if (starting != ended && handingOver != null && !starting.overtakenByCancel && !starting.retired) {
                    underWay.add(handingOver.asMono());
                }
            }
            if (!handedOverAgain && underWay.isEmpty()) {
                wrappedCallDecided(subscriptionId);
            }
        }
        if (handedOverAgain) {
            return Mono.empty();
        }
        if (underWay.isEmpty()) {
            return cancelInWrappedModel(delegate, subscriptionId);
        }
        // The hand-over ends on the thread of the subscribe that made it, which the cancel must not run on
        Mono<Void> cancelled = Mono.when(underWay).onErrorResume(__ -> Mono.empty())
                .publishOn(Schedulers.boundedElastic())
                .then(Mono.defer(() -> cancelUnlessHandedOverAgain(delegate, subscriptionId, ended)))
                .cache();
        cancelled.subscribe(unused -> {
        }, unused -> {
        });
        return cancelled;
    }

    // Called once, and as soon as it is called, with the call decided, see wrappedCallDecided. Cached, so a cancel of
    // the id that waits for it does not cancel again. A failure is not swallowed, since the subscription can then still
    // be in the wrapped model. The cancel that waits for this fails with it, and a shutdown, which returns nothing to
    // fail, logs it.
    private Mono<Void> cancelInWrappedModel(SubscriptionModel delegate, String subscriptionId) {
        Mono<Void> cancelled = endsWithTheCall(subscriptionId, Mono.defer(() -> delegate.cancelSubscription(subscriptionId))).cache();
        cancelled.subscribe(unused -> {
        }, throwable -> {
            if (shutdown) {
                log.error("Could not cancel subscription {} in the wrapped model {} during shutdown, after that model took the subscribe. That model may still hold the subscription, though its action no longer runs.",
                        subscriptionId, subscription.getClass().getName(), throwable);
            }
        });
        return cancelled;
    }

    // Tells a cancel of the id that found this hand-over under way that it has ended, once what follows it has, with
    // the error that ended it
    private void handedOver(PositionWriter writer, Mono<Void> after) {
        final Sinks.@Nullable Empty<Void> handingOver;
        synchronized (positionLock) {
            handingOver = writer.handingOver;
            writer.handingOver = null;
        }
        if (handingOver != null) {
            after.subscribe(unused -> {
            }, handingOver::tryEmitError, handingOver::tryEmitEmpty);
        }
    }

    private static CancellationException cancelledBeforeItStarted(String subscriptionId) {
        return new CancellationException("Subscription " + subscriptionId + " was cancelled before it started");
    }

    // Called under positionLock for a retired writer. What ends the waitUntilStarted() of a subscription handed over
    // that the model starts again in the wrapped model, which is a shutdown when the shutdown retired the writer.
    private static RuntimeException endedBeforeItStarted(PositionWriter writer, String subscriptionId) {
        return writer.retiredByShutdown ? new SubscriptionModelShutdownException() : cancelledBeforeItStarted(subscriptionId);
    }

    // Called under positionLock, where this model decides to send the wrapped model a cancel, a pause or a resume of the
    // id, right before it sends it. A subscribe of the id is refused until the call has ended, see refusesSubscribeOf,
    // and a cancel of the id completes only once no such call is in flight, see noWrappedCallInFlight. Each call
    // decided ends once, with wrappedCallEnded.
    private void wrappedCallDecided(String subscriptionId) {
        wrappedCallsInFlight.computeIfAbsent(subscriptionId, __ -> new WrappedCallsInFlight()).count++;
    }

    private void wrappedCallEnded(String subscriptionId) {
        Sinks.@Nullable Empty<Void> noneInFlight = null;
        synchronized (positionLock) {
            @Nullable WrappedCallsInFlight calls = wrappedCallsInFlight.get(subscriptionId);
            if (calls != null && --calls.count == 0) {
                wrappedCallsInFlight.remove(subscriptionId);
                noneInFlight = calls.noneInFlight;
            }
        }
        if (noneInFlight != null) {
            noneInFlight.tryEmitEmpty();
        }
    }

    // A call decided with wrappedCallDecided, which ends at its first signal or at a cancel of what waits for it. Ends
    // before that signal goes on, so whatever waits for the call finds the refusal ended.
    private Mono<Void> endsWithTheCall(String subscriptionId, Mono<Void> call) {
        AtomicBoolean ended = new AtomicBoolean();
        Runnable end = () -> {
            if (ended.compareAndSet(false, true)) {
                wrappedCallEnded(subscriptionId);
            }
        };
        return call.doOnTerminate(end).doOnCancel(end);
    }

    // Completes at the first moment from now on that no call decided with wrappedCallDecided is in flight for the id
    private Mono<Void> noWrappedCallInFlight(String subscriptionId) {
        synchronized (positionLock) {
            @Nullable WrappedCallsInFlight calls = wrappedCallsInFlight.get(subscriptionId);
            return calls == null ? Mono.empty() : calls.noneInFlight.asMono();
        }
    }

    // The caller's action, skipped for an event delivered once the writer is retired or a cancel overtook it
    private Function<CloudEvent, Mono<Void>> actionWhileLive(PositionWriter writer, Function<CloudEvent, Mono<Void>> action) {
        return cloudEvent -> retiredOrOvertaken(writer) ? Mono.empty() : action.apply(cloudEvent);
    }

    private boolean retiredOrOvertaken(PositionWriter writer) {
        synchronized (positionLock) {
            return writer.retired || writer.overtakenByCancel;
        }
    }

    private @Nullable Registration refusedRegistrationNow(PositionWriter writer) {
        synchronized (positionLock) {
            return refusedRegistration(writer);
        }
    }

    // Registered in the same step that a cancel of the id retires the registered writer and marks the starting ones
    // overtaken, and that a shutdown retires every writer and clears the ids handed over, so each of them runs either
    // wholly before this or wholly after it. One that ran while the wrapped model took the subscribe is found here, and
    // the caller cancels the subscription there again.
    private Registration registerDelegated(String subscriptionId, PositionWriter writer) {
        synchronized (positionLock) {
            @Nullable Registration refused = refusedRegistration(writer);
            if (refused != null) {
                writer.retired = true;
                return refused;
            }
            registerWriter(subscriptionId, writer);
            delegatedSubscriptionIds.add(subscriptionId);
            return Registration.REGISTERED;
        }
    }

    // What keeps a subscribe from being handed over or registering, or null when nothing does. Called under
    // positionLock, which a cancel changes the writer under. The shutdown flag is set before a shutdown takes that lock,
    // and read here last.
    private @Nullable Registration refusedRegistration(PositionWriter writer) {
        if (writer.overtakenByCancel) {
            return Registration.OVERTAKEN;
        }
        if (shutdown) {
            return Registration.SHUT_DOWN;
        }
        return null;
    }

    // The caller's action with the checkpoint save behind it, which is the whole of what this model adds to a delivery.
    private Function<CloudEvent, Mono<Void>> persistingAction(String subscriptionId, PositionWriter writer, Function<CloudEvent, Mono<Void>> action) {
        // One per subscription, so an EveryN configured for the whole model counts this subscription's events only
        Predicate<CloudEvent> persistCheckpoint = EveryN.forOneSubscription(config.persistCloudEventPositionPredicate);
        // A start again hands the wrapped model a second action for the writer, whose events don't wait for settled
        QuietSaves quietSaves = new QuietSaves(writer.quietSaves == null ? writer.settled : null, writer.startsFromAStoredPosition);
        writer.quietSaves = quietSaves;
        return cloudEvent -> {
            AtomicBoolean stored = new AtomicBoolean();
            Mono<Void> delivered = action.apply(cloudEvent)
                    .then(Mono.deferContextual(context -> {
                        if (!persistCheckpoint.test(cloudEvent)) {
                            return Mono.empty();
                        }
                        // The checkpoint the wrapped model put in the context for this very event, which holds the
                        // events a catch-up acknowledged next to the position the event carries, see ADR 192
                        Checkpoint checkpoint = context.<CheckpointCandidate>getOrEmpty(CheckpointCandidate.CONTEXT_KEY)
                                .filter(candidate -> candidate.isFor(cloudEvent))
                                .map(CheckpointCandidate::checkpoint)
                                .orElseGet(() -> getCheckpointOrThrowIAE(cloudEvent));
                        return writePosition(subscriptionId, writer, checkpoint, () -> savePosition(subscriptionId, writer, checkpoint)
                                .doOnSuccess(__ -> {
                                    stored.set(true);
                                    quietSaves.wrote();
                                }), Mono.empty()).then();
                    }));
            // Counted as ended once, before a completion, an error or a cancel goes on to the wrapped model, which can
            // start the next delivery from it. Under the monitor of quietSaves, so whichever comes second waits until
            // the first has counted the end.
            return Mono.defer(() -> {
                AtomicBoolean ended = new AtomicBoolean();
                Runnable end = () -> {
                    synchronized (quietSaves) {
                        if (ended.compareAndSet(false, true)) {
                            beforeADeliveryEndIsCounted.run();
                            quietSaves.deliveryEnded(stored.get());
                        }
                    }
                };
                quietSaves.deliveryStarted();
                return delivered.doOnTerminate(end).doOnCancel(end);
            });
        };
    }

    // Asked by a wrapped model that reports quiet positions. Answers a save of the quiet position once the interval has
    // passed since the subscription's last save, and only while no event is being delivered and the latest one was
    // stored, since the quiet position would otherwise move the checkpoint past an event that isn't. Before the first
    // event, only when the subscription started from a stored position, see QuietSaves.
    private Mono<Function<Checkpoint, Mono<Void>>> quietPositionSaverFor(String subscriptionId) {
        @Nullable Duration interval = config.quietPositionSaveInterval;
        final @Nullable PositionWriter writer;
        synchronized (positionLock) {
            writer = positionWriters.get(subscriptionId);
        }
        @Nullable QuietSaves quietSaves = writer == null ? null : writer.quietSaves;
        if (interval == null || writer == null || quietSaves == null || !quietSaves.allowed() || System.nanoTime() - quietSaves.lastWrite < interval.toNanos()) {
            return Mono.empty();
        }
        return Mono.just(quietPosition -> saveQuietPosition(subscriptionId, writer, quietSaves, quietPosition));
    }

    // Through writePosition, as the position after an event, so a cancel that retired the writer waits for the save or
    // keeps it from starting. A failure fails the Mono the wrapped model waits for, which reads again from the position
    // it had and reports the quiet position again.
    private Mono<Void> saveQuietPosition(String subscriptionId, PositionWriter writer, QuietSaves quietSaves, Checkpoint quietPosition) {
        // A quiet position the wrapped model reports before the subscription is started again from an earlier position
        // comes after events its action skipped, see settledThen
        Mono<Boolean> goesOn = quietSaves.settled == null ? Mono.just(true) : quietSaves.settled.map(Optional::isEmpty).onErrorReturn(false);
        // Nor is a quiet position saved for a run of the wrapped model that a pause, a stop or a cancel closed, since a
        // later run of the id may have moved on from it. The run that replaces it reads only once this save has ended,
        // see beforeReading.
        return Mono.deferContextual(context -> {
            @Nullable NativeRun run = NativeRun.in(context);
            return goesOn.flatMap(go -> !go || !quietSaves.allowed() || (run != null && !run.isOpen()) ? Mono.<Void>empty()
                    : writePosition(subscriptionId, writer, quietPosition, () -> savePosition(subscriptionId, writer, quietPosition).doOnSuccess(__ -> quietSaves.wrote()), Mono.empty()).then());
        });
    }

    // Asked by a wrapped model that restarts a subscription after its history was lost, before the change stream opens
    // at restartedFrom. Stored now rather than with the next event or quiet position, since a process that stops before
    // then would resume from the lost position and skip everything written since the restart. Through writePosition and
    // savePosition as saveQuietPosition does, so a refusal by a newer stored version ends the run and the subscription
    // starts again from the stored checkpoint. Nothing is stored for a run a pause, a stop or a cancel closed
    private Mono<Void> storeRestartPosition(String subscriptionId, Checkpoint restartedFrom, NativeRun run) {
        return Mono.defer(() -> {
            final @Nullable PositionWriter writer;
            synchronized (positionLock) {
                writer = positionWriters.get(subscriptionId);
            }
            return writer == null || !run.isOpen() ? Mono.<Void>empty()
                    : writePosition(subscriptionId, writer, restartedFrom, () -> savePosition(subscriptionId, writer, restartedFrom), Mono.empty()).then();
        });
    }

    // The read gate of the wrapped model, see writesInFlightEnded. A new run of the id also reads only once the position
    // a resumeSubscription(String, StartAt) resumed it at is stored, see resumeStoreFor.
    private Mono<Void> beforeReading(String subscriptionId) {
        return writesInFlightEnded(subscriptionId).then(Mono.defer(() -> {
            synchronized (positionLock) {
                @Nullable Mono<Void> resumeStore = resumeStoresInFlight.get(subscriptionId);
                return resumeStore == null ? Mono.<Void>empty() : resumeStore;
            }
        }));
    }

    // A new run of the id reads only once every checkpoint write in flight for the id has ended, whichever writer
    // started it, so nothing the run delivers or reports is saved before a write of an earlier run, which could then
    // put the checkpoint back. A failed write fails nothing here, since the run that made it reported that failure
    // already.
    private Mono<Void> writesInFlightEnded(String subscriptionId) {
        return Mono.defer(() -> {
            List<Mono<Void>> inFlight;
            synchronized (positionLock) {
                @Nullable SequencedMap<Mono<Void>, WriteInFlight> writes = positionWritesInFlight.get(subscriptionId);
                inFlight = writes == null ? List.of() : List.copyOf(writes.sequencedKeySet());
            }
            return inFlight.isEmpty() ? Mono.<Void>empty() : Mono.when(inFlight).onErrorComplete();
        });
    }

    // On the condition that the takeover of a delete of the id set for the generation, see takeOverPositionDelete, and
    // as with no delete running otherwise. A refusal by a newer stored version is raised as NewerCheckpointRefusal, so the
    // wrapped model ends the run instead of retrying a save no attempt can make, and retires the writer first, see
    // retireRefused. A storage that keeps a checkpoint generation refuses the save with NewerCheckpointRefusal too once
    // another node moved the checkpoint earlier after the writer began, see writePosition and CheckpointGeneration, and
    // the subscription then starts again from the stored checkpoint, see startAgainAfterRefusal
    private Mono<Checkpoint> savePosition(String subscriptionId, PositionWriter writer, Checkpoint checkpoint) {
        @Nullable CheckpointWriteCondition condition = writer.takeOver.writeCondition;
        Mono<Checkpoint> save = condition == null ? storage.save(subscriptionId, checkpoint)
                : storage.save(subscriptionId, checkpoint, condition)
                .onErrorMap(e -> NewerCheckpointRefusal.refuses(e, subscriptionId, condition), NewerCheckpointRefusal::of);
        return save.doOnError(NewerCheckpointRefusal.class, refusal -> retireRefused(subscriptionId, writer, refusal));
    }

    // The reactor counterpart of the blocking DurableSubscriptionModel#generateStartAtPositionFrom, for the
    // subscription-model default of a subscription handed to the wrapped model. Read before the hand-over, so what the
    // wrapped model receives is a position and not something it has to resolve later. It resolves the position again
    // whenever it restarts a change stream, on a scheduler thread where waiting for a reactive read is refused
    // outright, which would leave a subscription that hit one transient storage error unable to ever start. Reading
    // before the hand-over also reads the position before the subscription is registered, so one registered while the
    // wrapped model is stopped begins from the call rather than from wherever the feed has reached when it is finally
    // started. A shutdown ends the read, since a read of where the feed is may never answer, and so does a cancel of
    // the id, with OvertakenByCancel. A read that is slow to answer is logged at WARN while it runs. Nothing is written
    // here, so a subscribe the wrapped model refuses leaves storage as it was, see startAtTheCall.
    private Mono<StartAt> readStartPosition(String subscriptionId, StartAt startAt, PositionWriter writer, Mono<Checkpoint> present) {
        Mono<StartAt> ended = shutDown.asMono().then(Mono.error(SubscriptionModelShutdownException::new));
        Mono<StartAt> resolved = startAtTheCall(subscriptionId, startAt, writer, positionOfTheWrappedModel(subscriptionId, present))
                .contextWrite(writer.checkpointGeneration::putIn)
                // A checkpoint here is the one storage held or the one recorded for the subscription, and the model
                // default is what startWhenNoStartPositionCanBeRecorded starts from with nothing recorded
                .doOnNext(resolvedStartAt -> writer.startsFromAStoredPosition = !resolvedStartAt.isDefault());
        return Mono.firstWithSignal(warnWhileNotHandedOver(subscriptionId, resolved), ended, writer.overtaken.asMono().then(Mono.empty()));
    }

    // Where a dynamic StartAt that answered now is handed to the wrapped model from, which is where the feed was at the
    // call, read again after each failure of the read. What globalCheckpointAsOfNow() threw at the call fails it at
    // once. An empty read refuses the subscribe with dynamicNowAnsweredNothing, unless
    // startWhenNoStartPositionCanBeRecorded hands over now as it is. A cancel of the id or a shutdown ends the wait.
    private Mono<StartAt> fromThePresent(String subscriptionId, PositionWriter writer, PresentRead present, StartAt now) {
        Mono<Checkpoint> read = untilPresentIsRead(present).flatMap(Mono::justOrEmpty);
        return untilEnded(writer, positionOfTheWrappedModel(read, () -> dynamicNowAnsweredNothing(subscriptionId))
                .map(StartAt::checkpoint)
                .defaultIfEmpty(now));
    }

    // read, with a WARN every STILL_WAITING_FOR_A_POSITION_READ_EVERY for as long as a subscription waits for it to
    // answer before it is handed to the wrapped model
    private <T> Mono<T> warnWhileNotHandedOver(String subscriptionId, Mono<T> read) {
        return Mono.defer(() -> {
            Disposable warnings = Flux.interval(STILL_WAITING_FOR_A_POSITION_READ_EVERY, STILL_WAITING_FOR_A_POSITION_READ_EVERY)
                    .subscribe(tick -> log.warn("Subscription {} is still waiting for its start position to be read, after {} seconds. It is handed to the wrapped model {} once that read answers.",
                            subscriptionId, (tick + 1) * STILL_WAITING_FOR_A_POSITION_READ_EVERY.toSeconds(), subscription.getClass().getName()));
            return read.doFinally(__ -> warnings.dispose());
        });
    }

    // resolveStartAt for the subscription-model default of a subscribe handed to the wrapped model. The start position
    // is read from storage, which a delete of the id taken over does not hold up, or from seed, where the wrapped model
    // was at the call, when storage holds nothing. Recording it, and waiting for a delete taken over, runs only once the
    // wrapped model has taken the subscribe, and writer.settled ends when both have. So a subscribe the wrapped model
    // refuses, a duplicate or an unsupported filter, records nothing. The wrapped model gets the position read, and an
    // event it delivers before writer.settled ends waits for it, see settledThen. writer.settled answers the
    // position to start the subscription again from when the one recorded is earlier than the one handed over, and
    // nothing otherwise. A later one recorded in place of the position read from storage only means events delivered
    // twice, so the subscription keeps going.
    private Mono<StartAt> startAtTheCall(String subscriptionId, StartAt startAt, PositionWriter writer, Mono<Checkpoint> seed) {
        TakeOver takeOver = writer.takeOver;
        Mono<Checkpoint> stored = readStoredPosition(subscriptionId, takeOver).cache();
        Mono<Checkpoint> wrappedModelAt = seed.cache();
        Mono<Checkpoint> handedOver = stored.switchIfEmpty(wrappedModelAt);
        Mono<Optional<Checkpoint>> startsAgainFrom = stored
                .flatMap(read -> takeOver.writtenBack == null ? Mono.just(read) : holdStartPosition(subscriptionId, read, takeOver, writer))
                .map(__ -> Optional.<Checkpoint>empty())
                .switchIfEmpty(Mono.defer(() -> wrappedModelAt.flatMap(read -> pinStartPosition(subscriptionId, read, writer)
                        .map(recorded -> read.asString().equals(recorded.asString()) ? Optional.<Checkpoint>empty() : Optional.of(recorded)))));
        // A start from the present, which startWhenNoStartPositionCanBeRecorded allows, records nothing and waits for
        // nothing. One from a checkpoint waits for the deletes taken over too, which never fail, see writeBack.
        writer.settled = startsAgainFrom
                .flatMap(again -> takeOver.beforeStorage.thenReturn(again))
                .defaultIfEmpty(Optional.empty())
                // Before anything that waits for it hears of the failure, so no event reaches the action after it
                .doOnError(__ -> {
                    synchronized (positionLock) {
                        writer.retired = true;
                    }
                })
                // Subscribed apart from what readStartPosition returns, so the cached storage read records its
                // generation whichever of the two subscribes to it first
                .contextWrite(writer.checkpointGeneration::putIn)
                .cache();
        // Marked as read from storage, so the wrapped model may suppress a live copy of an event the checkpoint
        // acknowledges, see ADR 192
        Mono<StartAt> resolved = handedOver.map(checkpoint -> GoverningCheckpoint.governing(StartAt.checkpoint(checkpoint), subscriptionId));
        return config.startWhenNoStartPositionCanBeRecorded ? resolved.defaultIfEmpty(startAt) : resolved;
    }

    // Where the wrapped model was when present was taken, for a subscription from the model default that storage holds
    // nothing for. An empty answer is refused unless startWhenNoStartPositionCanBeRecorded lets the subscription start
    // without it.
    private Mono<Checkpoint> positionOfTheWrappedModel(String subscriptionId, Mono<Checkpoint> present) {
        return positionOfTheWrappedModel(present, () -> positionSourceAnsweredNothing(subscriptionId));
    }

    // positionOfTheWrappedModel, refusing an empty answer with answeredNothing
    private Mono<Checkpoint> positionOfTheWrappedModel(Mono<Checkpoint> present, Supplier<IllegalStateException> answeredNothing) {
        return config.startWhenNoStartPositionCanBeRecorded
                ? present
                : present.switchIfEmpty(Mono.error(answeredNothing));
    }

    // Where the wrapped model's feed is at this call, as globalCheckpointAsOfNow() answers it. Taken here and read only
    // when subscribed to, so a read that answers late, or is subscribed to late, still answers for this moment, as
    // globalCheckpointAsOfNow() requires of the wrapped model. What the call throws fails each subscriber of read.
    // Every Throwable is caught, an Error or a checked exception thrown from Kotlin too. A subscribe calls this after it
    // took the delete of a cancel over, and a throw from here would skip giving that delete back.
    private Moment asOfNow(String subscriptionId) {
        String wrappedModel = subscription.getClass().getName();
        try {
            return new Moment(subscriptionId, wrappedModel, subscription.globalCheckpointAsOfNow(), null);
        } catch (Throwable e) {
            return new Moment(subscriptionId, wrappedModel, Mono.error(e), e);
        }
    }

    // What asOfNow() took for subscription subscriptionId. threw is what globalCheckpointAsOfNow() threw instead of
    // returning a Mono, which no read again can answer, since the wrapped model never took the moment. A subscription
    // that starts without reading the moment, from a checkpoint for one, would leave threw unreported, so unread() logs
    // it at WARN, once, unless something read the moment and reported it first. A dynamic start that opts out and
    // answers StartAt.now() at a later start reads the moment after unread() logged it, and reports threw again then.
    private static final class Moment {
        private final String subscriptionId;
        private final String wrappedModel;
        private final Mono<Checkpoint> read;
        private final @Nullable Throwable threw;
        // Set once something that reports what the read fails with has asked for the read, or unread() has logged threw
        private final AtomicBoolean reported = new AtomicBoolean();

        private Moment(String subscriptionId, String wrappedModel, Mono<Checkpoint> read, @Nullable Throwable threw) {
            this.subscriptionId = subscriptionId;
            this.wrappedModel = wrappedModel;
            this.read = read;
            this.threw = threw;
        }

        // The read, for a subscriber that reports what it fails with
        Mono<Checkpoint> read() {
            return readThrough(read);
        }

        // The read, for one started at once, before anything that reports what it fails with asks for it, see
        // readThrough
        Mono<Checkpoint> readAhead() {
            return read;
        }

        // started, a read that readAhead() started, for a subscriber that reports what it fails with
        <T> Mono<T> readThrough(Mono<T> started) {
            return threw == null ? started : started.doOnSubscribe(__ -> reported.set(true));
        }

        @Nullable Throwable threw() {
            return threw;
        }

        // For a subscriber that reports threw without subscribing to read()
        void markReported() {
            reported.set(true);
        }

        // Logs threw at WARN, for a moment that nothing has read so far, unless something reported it already
        void unread() {
            if (threw != null && reported.compareAndSet(false, true)) {
                log.warn("The wrapped model {} threw when asked where its feed was for subscription {}. Nothing has read that position to report what it threw.",
                        wrappedModel, subscriptionId, threw);
            }
        }
    }

    // Where the feed was at moment, for a subscription that starts from StartAt.now(), so each start and resume
    // before its first event begins from that moment and not from wherever the feed has reached by then. Read at once
    // and kept once it has answered, so a start much later does not depend on the wrapped model remembering the moment.
    // A read that fails is not kept, so the next start reads it again, see untilPresentIsRead. Empty when the wrapped
    // model answers nothing.
    private PresentRead readPresent(String subscriptionId, Moment moment) {
        PresentRead present = new PresentRead(subscriptionId);
        present.readAsOf(moment);
        // The read logs its own failure, see PresentRead
        present.readAhead().onErrorComplete().subscribe();
        return present;
    }

    // present until it answers, read again after each failed read with a delay that about doubles, see retryAfter.
    // Each failed read logs its WARN, and a read that is slow to answer is waited for with a WARN while this waits,
    // see PresentRead. Disposing what subscribed to this ends the wait, its warnings and its delays, but not a read
    // that runs, which only PresentRead.end() cancels. What globalCheckpointAsOfNow() threw at the call fails this.
    private Mono<Optional<Checkpoint>> untilPresentIsRead(PresentRead present) {
        return present.answer().repeatWhenEmpty(failedReads -> failedReads.concatMap(failed -> Mono.delay(retryAfter(failed + 1))));
    }

    // waiting, failed once a cancel of the id overtakes the subscribe of writer or this model is shut down
    private <T> Mono<T> untilEnded(PositionWriter writer, Mono<T> waiting) {
        return Mono.firstWithSignal(waiting, writer.overtaken.asMono().then(Mono.<T>never()),
                shutDown.asMono().then(Mono.<T>error(SubscriptionModelShutdownException::new)));
    }

    // read, with a WARN every STILL_WAITING_FOR_A_POSITION_READ_EVERY for as long as what subscribed to it waits for an
    // answer. The read itself is left running.
    private <T> Mono<T> warnWhileUnanswered(String subscriptionId, Mono<T> read) {
        return Mono.defer(() -> {
            Disposable warnings = warnEvery(subscriptionId);
            return read.doFinally(__ -> warnings.dispose());
        });
    }

    // Logs every STILL_WAITING_FOR_A_POSITION_READ_EVERY that subscription subscriptionId still waits for a read of where
    // the feed was, until disposed
    private static Disposable warnEvery(String subscriptionId) {
        return Flux.interval(STILL_WAITING_FOR_A_POSITION_READ_EVERY, STILL_WAITING_FOR_A_POSITION_READ_EVERY)
                .subscribe(tick -> log.warn("Subscription {} is still waiting for the wrapped model to answer where its feed was, after {} seconds. The subscription starts once that read answers.",
                        subscriptionId, (tick + 1) * STILL_WAITING_FOR_A_POSITION_READ_EVERY.toSeconds()));
    }

    // Where the feed is at this call, read once and remembered, so a subscription that is not started yet can begin
    // from here. A read that fails, and one that answers nothing, both refuse a subscription at the model default
    // instead, see resolveStartAt. Reading again when the subscription starts would answer with wherever the feed has
    // reached by then, and starting from that skips everything written while the subscription waited, which is the
    // whole of what reading at registration is for. The moment is taken at this call, see asOfNow, so nothing waits
    // for the read to answer.
    // An empty answer is the unresolvable problem the wrapped model documents rather than a position, so it refuses
    // for the same reason. Cached, so the read runs once and every subscriber sees the same outcome.
    //
    // abandoned fails once a cancel of the id has ended what the read is for, and a shutdown does the same. Either
    // cancels the read in the wrapped model, which then reports nothing, and the read fails with that error.
    private Mono<Checkpoint> capturePositionNow(String subscriptionId, Sinks.Empty<Void> abandoned, Moment moment) {
        Mono<Checkpoint> asOfNow = moment.read();
        Mono<Checkpoint> positionNow = config.startWhenNoStartPositionCanBeRecorded
                ? asOfNow
                : asOfNow.switchIfEmpty(Mono.error(() -> positionSourceAnsweredNothing(subscriptionId)));
        Mono<Checkpoint> reported = positionNow
                .doOnError(throwable -> log.warn("Could not read the current position for subscription {}. If its start position resolves to the subscription-model default, this failure refuses it when it starts, unless by then a checkpoint is stored for it. Any other start position is not refused by this failure", subscriptionId, throwable));
        return Mono.firstWithSignal(reported, abandoned.asMono().then(Mono.never()),
                        shutDown.asMono().then(Mono.error(SubscriptionModelShutdownException::new)))
                .cache();
    }

    // capturePositionNow for a subscribe on a running model, which asks the wrapped model only once storedAtTheCall
    // answered that storage holds nothing. When storage holds a checkpoint it fails
    // with CheckpointStored instead, since that checkpoint is where the subscription starts and nothing uses this read
    // then. A storage that fails is answered with the read, so the subscription has it where it would have without
    // asking storage first. What globalCheckpointAsOfNow() threw is logged at WARN when storage holds a checkpoint,
    // since nothing reads the moment then, see Moment.unread. A cancel that ends abandoned before storage answers
    // drops what was thrown unlogged, since nothing reads the position after a cancel.
    private Mono<Checkpoint> capturePositionUnlessStored(String subscriptionId, Mono<Checkpoint> storedAtTheCall, Sinks.Empty<Void> abandoned) {
        Moment moment = asOfNow(subscriptionId);
        Mono<Checkpoint> positionNow = capturePositionNow(subscriptionId, abandoned, moment);
        return Mono.firstWithSignal(storedAtTheCall.hasElement().onErrorReturn(false), abandoned.asMono().then(Mono.<Boolean>never()))
                .flatMap(stored -> {
                    if (stored) {
                        moment.unread();
                        return Mono.<Checkpoint>error(new CheckpointStored(subscriptionId));
                    }
                    return positionNow;
                })
                .cache();
    }

    // Starts a read from capturePositionNow, so it reads where the feed is now even when nothing else subscribes to it
    // until later. The error consumer keeps a failed read off Operators.onErrorDropped. Reporting it is
    // capturePositionNow's job, and it does it once.
    private static void startReading(Mono<Checkpoint> positionNow) {
        positionNow.subscribe(unused -> {
        }, throwable -> {
        });
    }

    // A read that could not answer does not settle the registration on its own. A checkpoint stored for this
    // subscription is where it starts, and this read is never consulted then, so asking storage is what tells a
    // subscription that is about to be refused from one that will start on what it has run before. Only storage
    // answering that it holds nothing settles it. A storage that cannot answer at all leaves this waiting, since a
    // read that failed here says nothing about what the read at start will find.
    private Mono<Void> refusalOnceNothingIsStored(String subscriptionId, Mono<Checkpoint> positionNow) {
        return readStoredPosition(subscriptionId)
                .onErrorResume(__ -> Mono.never())
                .flatMap(__ -> Mono.<Void>never())
                .switchIfEmpty(positionNow.then(Mono.<Void>never()));
    }

    // No original throwable to carry here, since answering nothing is how the wrapped model reports a problem it
    // cannot resolve, so this is what names the subscription and the way past it. Built at capturePositionNow's read
    // failure too, before storage is asked, so it cannot claim storage holds nothing: a checkpoint stored by then, or
    // a start position of its own that doesn't resolve to the model default, still lets the subscription start
    // despite this failure, and only the caller
    // consulting storage afterwards, in refusalOnceNothingIsStored or resolveStartAt, settles whether it is refused.
    private IllegalStateException positionSourceAnsweredNothing(String subscriptionId) {
        return new IllegalStateException("The wrapped subscription model " + subscription.getClass().getName() +
                                         " answered nothing when asked for the current position for subscription " +
                                         subscriptionId + ", which is how it reports a problem it cannot resolve. A " +
                                         "checkpoint already stored for it, or a start position of its own that doesn't " +
                                         "resolve to the model default, still lets " +
                                         "it start despite this failure; only when neither holds is the registration " +
                                         "refused rather than started from wherever the feed has reached by then, " +
                                         "which would skip whatever was written while it waited. Starting it is what " +
                                         "releases the id, so register it again after that, or after " +
                                         "cancelSubscription(String), once the model can answer. Subscribing with a " +
                                         "StartAt of your own that doesn't resolve to the model default records no " +
                                         "position and carries no such guarantee. To " +
                                         "start anyway, accepting that loss window, configure " +
                                         "ReactorDurableSubscriptionModelConfig.startWhenNoStartPositionCanBeRecorded(true), " +
                                         "or set occurrent.subscription.start-when-no-start-position-can-be-recorded=true " +
                                         "when using the Spring Boot starter.");
    }

    private IllegalStateException firstPositionCanBeOverwritten(String subscriptionId) {
        return new IllegalStateException("Checkpoint storage " + storage.getClass().getName() + " does not evaluate " +
                                         "write conditions for subscription " + subscriptionId + ", so the first " +
                                         "position recorded for it could only be written unconditionally. Two nodes " +
                                         "recording a first position for this subscription at the same moment could " +
                                         "then overwrite each other's and lose the events between the two positions. " +
                                         "The subscription is therefore refused before anything is written. Use a " +
                                         "storage that evaluates CheckpointWriteCondition.ifAbsent() and answers true " +
                                         "from evaluatesWriteConditionsFor(String) for this subscription. To start " +
                                         "anyway, accepting that loss, configure " +
                                         "ReactorDurableSubscriptionModelConfig.startWhenFirstPositionCanBeOverwritten(true), " +
                                         "or, when a Spring Boot starter built this model, set " +
                                         "occurrent.subscription.start-when-first-position-can-be-overwritten=true. " +
                                         "A subscription with a checkpoint already " +
                                         "stored, or with a StartAt of its own that doesn't resolve to the model " +
                                         "default, records no first position and is never refused this way.");
    }

    // Refuses a dynamic StartAt that answered StartAt.now() and is handed to the wrapped model, when the read of where
    // the feed was at the call answers nothing. The failed hand-over releases the id, see startedLater.
    private IllegalStateException dynamicNowAnsweredNothing(String subscriptionId) {
        return new IllegalStateException("The StartAt.dynamic(..) function of subscription " + subscriptionId +
                                         " answered StartAt.now(), and the wrapped subscription model " +
                                         subscription.getClass().getName() + " answered nothing when asked where its " +
                                         "feed was when subscribe(..) was called. So the subscription doesn't start, " +
                                         "since starting it from wherever the feed has reached when it is handed to the " +
                                         "wrapped model would skip what was written since subscribe(..) was called. " +
                                         "Nothing holds the id after this failure, so subscribe it again once the " +
                                         "wrapped model can answer, without calling cancelSubscription(String) first. " +
                                         "To start anyway from StartAt.now(), accepting that gap, configure " +
                                         "ReactorDurableSubscriptionModelConfig.startWhenNoStartPositionCanBeRecorded(true), " +
                                         "or set occurrent.subscription.start-when-no-start-position-can-be-recorded=true " +
                                         "when using the Spring Boot starter.");
    }

    // Run under the monitor, and calls nothing outside this model. Puts the subscription into the map it belongs in and
    // registers its writer, so a duplicate subscribe, a pause, a cancel or a shutdown of the id that comes after sees
    // it. startReserved does the rest once the monitor is released. positionNow is the read of where the feed was at
    // registration, already subscribed, and null for a registration with a start position of its own.
    private Reservation reserveInternalSubscription(String subscriptionId, @Nullable SubscriptionFilter filter, AtomicReference<StartAt> currentStartAt,
                                                    Function<CloudEvent, Mono<Void>> action, @Nullable Mono<Checkpoint> positionNow,
                                                    @Nullable Mono<Checkpoint> positionAtRegistration, @Nullable PresentRead present,
                                                    @Nullable InternalSubscription replaced, Sinks.Empty<Void> readsAbandoned, List<TakeOver> takenOverBefore) {
        // One stable identity for the subscription's whole lifetime, put into its map before anything subscribes and
        // never replaced, so a remove of the id with this value takes out this subscription and no other. A dispose
        // that comes before the subscribe below makes the swap dispose what it is given then.
        Disposable.Swap disposable = Disposables.swap();
        if (!running) {
            // The model is stopped, so nothing subscribes to the feed and waitUntilStarted() does not complete for a
            // subscription that won't deliver anything until start(true) or resumeSubscription starts it.
            //
            // Hold where the feed was at registration, because starting this subscription later would otherwise
            // begin wherever the feed had reached by then, skipping everything written while it waited. Nothing is
            // stored until the subscription starts, so one that never starts leaves nothing behind. A read that could
            // not answer refuses the subscription when it starts, which is where the model drops it, so getting it
            // back means registering it again rather than resuming. Only a registration that can still ask this model
            // where to begin has read for it. A concrete position is where the subscription begins whatever the feed
            // does while it waits. A dynamic one is not resolved until the subscription starts, so it is read for in
            // case it answers the model default then.
            StartAt startAtNow = currentStartAt.get();
            // A read that answered still leaves waitUntilStarted() waiting, since the subscription has not started and
            // will not until it is asked to. Only the model default is certain to begin from what was read, so only
            // that one can end the wait here with the reason it could not be read. A cancel ends it too.
            Sinks.Empty<Void> signal = Sinks.empty();
            Mono<Void> started = startAtNow.isDefault() && positionNow != null
                    ? Mono.firstWithSignal(signal.asMono(), refusalOnceNothingIsStored(subscriptionId, positionNow))
                    : signal.asMono();
            InternalSubscription internalSubscription = new InternalSubscription(disposable, currentStartAt, filter, action, signal, started,
                    replaced == null ? signal : replaced.heldSignal, positionNow, positionNow, present, readsAbandoned, takenOverBefore);
            sameSubscribeAs(replaced, internalSubscription);
            pausedSubscriptions.put(subscriptionId, internalSubscription);
            return new Reservation(subscriptionId, internalSubscription, replaced, false);
        }
        Sinks.Empty<Void> signal = Sinks.empty();
        InternalSubscription internalSubscription = new InternalSubscription(disposable, currentStartAt, filter, action, signal, signal.asMono(),
                replaced == null ? signal : replaced.heldSignal, positionNow, positionAtRegistration, present, readsAbandoned, takenOverBefore);
        sameSubscribeAs(replaced, internalSubscription);
        synchronized (positionLock) {
            registerWriter(subscriptionId, internalSubscription.writer);
        }
        runningSubscriptions.put(subscriptionId, internalSubscription);
        return new Reservation(subscriptionId, internalSubscription, replaced, true);
    }

    private static void sameSubscribeAs(@Nullable InternalSubscription replaced, InternalSubscription generation) {
        if (replaced != null) {
            generation.writer.subscribe = replaced.writer.subscribe;
        }
    }

    // Run after the monitor is released. Subscribes to the storage read and the wrapped model's feed, and has a dynamic
    // start position asked on a thread of this model's own, so what it throws fails the handle and not this call.
    // storedAtTheCall is what storage held when a subscribe asked it before reading where the feed is, and null where
    // nothing asked.
    //
    // Waits for nothing. The reads a start position comes from are of the moment of the call that registered the
    // subscription, or of its first start, however late they answer, see capturePositionNow and PresentRead. A dynamic
    // start position that has to wait for a write back is asked once that write back has ended, off this thread, see
    // resolveStartAt, so a start of the model opens every other subscription at once, and each that waits starts when
    // its own write back has ended.
    private Subscription startReserved(Reservation reservation, @Nullable StoredAtTheCall storedAtTheCall) {
        String subscriptionId = reservation.subscriptionId();
        InternalSubscription internalSubscription = reservation.subscription();
        // A resume can run while the pause that put the subscription aside still disposes it, so it is disposed here
        // too before the same subscription starts again
        @Nullable InternalSubscription replaced = reservation.replaced();
        if (replaced != null) {
            replaced.disposable.dispose();
        }
        Subscription handle = new ReactorDurableSubscription(subscriptionId, untilStartedOrShutDown(internalSubscription.started));
        if (!reservation.running()) {
            return handle;
        }
        // A cancel, a pause, a stop or a shutdown that came in since the monitor was released retired this generation
        // and ended its handle, so nothing starts for it
        if (retired(internalSubscription.writer)) {
            return handle;
        }
        PositionWriter writer = internalSubscription.writer;
        // Before anything of this generation reads or writes storage, see takeOverPositionDelete. Given back at once
        // when a cancel, a pause, a stop or a shutdown retired the generation meanwhile, since what retired it found
        // no takeover to give back.
        TakeOver takeOver = takeOverPositionDelete(subscriptionId);
        final boolean retiredMeanwhile;
        synchronized (positionLock) {
            retiredMeanwhile = writer.retired;
            if (!retiredMeanwhile) {
                writer.takeOver = takeOver;
            }
        }
        if (retiredMeanwhile) {
            giveBackPositionDelete(subscriptionId, takeOver, null);
            return handle;
        }
        Sinks.Empty<Void> startedSink = internalSubscription.signal;
        Sinks.Empty<Void> heldSignal = internalSubscription.heldSignal;
        AtomicReference<StartAt> currentStartAt = internalSubscription.currentStartAt;
        @Nullable SubscriptionFilter filter = internalSubscription.filter;
        Function<CloudEvent, Mono<Void>> action = internalSubscription.action;
        StartAt startAt = currentStartAt.get();
        // Where the feed is at the first start, for a dynamic start position that answers StartAt.now(). A subscription
        // from StartAt.now() itself brings where the feed was when it was registered.
        @Nullable PresentRead present = internalSubscription.present;
        if (present != null && startAt.isDynamic() && !present.hasMoment()) {
            present.readAsOf(asOfNow(subscriptionId));
        }
        // The reads of where the feed was log that they are still waiting while the subscription waits for them, see
        // warnWhileUnanswered
        @Nullable Mono<Checkpoint> positionNow = internalSubscription.positionNow == null ? null
                : warnWhileUnanswered(subscriptionId, internalSubscription.positionNow);
        Mono<StartAt> resolvedStartAt = resolveStartAt(subscriptionId, startAt, positionNow,
                internalSubscription.positionAtRegistration, present, writer, storedAtTheCall)
                .contextWrite(writer.checkpointGeneration::putIn);
        if (present != null) {
            // A dynamic start position that answered anything but StartAt.now() did not read where the feed was, see
            // Moment.unread. One that answers StartAt.now() at a later start still reads it.
            resolvedStartAt = resolvedStartAt.doOnSuccess(__ -> present.unread());
        }
        resolvedStartAt
                .flatMapMany(resolved -> {
                    currentStartAt.set(resolved);
                    return source(subscriptionId, filter, resolved, action, currentStartAt, true, writer, startedSink, heldSignal);
                })
                // An empty resolveStartAt means a dynamic StartAt opted out of starting (its function returned null),
                // so read from the original StartAt without durable position handling, mirroring the blocking model's
                // "delegate to the wrapped model" branch.
                .switchIfEmpty(Flux.defer(() -> source(subscriptionId, filter, currentStartAt.get(), action, currentStartAt, false, writer, startedSink, heldSignal)))
                // Last, so a pause, cancel or shutdown that disposed the subscription before this subscribe cancels it
                // before anything is requested, and one that comes after cancels it through the same swap
                .doOnSubscribe(subscription -> internalSubscription.disposable.update(subscription::cancel))
                .subscribe(unused -> {
                        }, throwable -> {
                            // A dynamic start position that throws gives the id back after a subscribe, and keeps a
                            // subscription that a resume or a start began paused. Released before the handle fails, so
                            // a caller that saw it fail can subscribe or resume the id again at once
                            if (writer.startPositionThrew) {
                                if (replaced == null) {
                                    log.error("Subscription {} did not start, since its start position threw", subscriptionId, throwable);
                                } else {
                                    log.error("The start position of subscription {} threw, so the subscription stays paused", subscriptionId, throwable);
                                }
                                releaseReservation(reservation);
                                endBeforeItStarted(internalSubscription, throwable);
                                return;
                            }
                            if (startsAgainAfterRefusal(subscriptionId, internalSubscription, throwable)) {
                                return;
                            }
                            log.error("Subscription {} terminated with an unrecoverable error", subscriptionId, throwable);
                            // internalSubscription is the only entry this generation ever puts under its id, and retire
                            // takes out its writer only, so both are unambiguous whenever the error comes
                            boolean dropped = runningSubscriptions.remove(subscriptionId, internalSubscription);
                            retire(subscriptionId, internalSubscription);
                            if (dropped) {
                                endPresentRead(internalSubscription);
                                // A generation that a pause put aside first keeps what it took over, for the resume.
                                // Given back before the waiter is told, so the cancel whose delete this is ends
                                // whatever a callback of the waiter does
                                if (!startedOrEnded(internalSubscription)) {
                                    giveBackUnlessWritten(subscriptionId, internalSubscription);
                                }
                            }
                            // Told after the id is removed, as a start position that throws is, since a waiter can
                            // subscribe the id again as soon as it is told
                            endBeforeItStarted(internalSubscription, throwable);
                        });
        return handle;
    }

    // Fails the generation's own handle with throwable, and the handle of the call that began its run when that one
    // still waits, which is the only handle there is for a generation a start of this model began. A generation that
    // had already started keeps that outcome, and so does the handle of its run.
    private static void endBeforeItStarted(InternalSubscription generation, Throwable throwable) {
        boolean ended = generation.signal.tryEmitError(throwable).isSuccess();
        if (ended && generation.heldSignal != generation.signal) {
            generation.heldSignal.tryEmitError(throwable);
        }
    }

    // Whether the generation subscribed to the feed or was ended already, since subscribing completes the signal. Only
    // the call that took the generation out of runningSubscriptions ends it, and subscribing comes before the feed can
    // fail, so nothing changes the answer for that call.
    private static boolean startedOrEnded(InternalSubscription generation) {
        return Boolean.TRUE.equals(generation.signal.scan(Scannable.Attr.TERMINATED));
    }

    // Gives back the deletes of the id that a generation which ended before it started took over, and those the
    // generations before it in its run took over, see takenOverBefore, as a subscribe that throws does. No
    // subscription needs the checkpoint those deletes were to remove then. A generation that wrote its start position
    // gives none back. Giving back one that an earlier generation of its run kept for good, by a position write that
    // ended after a resume handed it on, lets no delete go ahead, see giveBackPositionDelete, so that position stays
    // stored.
    private void giveBackUnlessWritten(String subscriptionId, InternalSubscription generation) {
        if (!wrotePosition(generation.writer)) {
            giveBackTakeOvers(subscriptionId, generation);
        }
    }

    private void giveBackTakeOvers(String subscriptionId, InternalSubscription generation) {
        giveBackPositionDelete(subscriptionId, generation.writer.takeOver, generation.writer);
        generation.takenOverBefore.forEach(takeOver -> giveBackPositionDelete(subscriptionId, takeOver, null));
    }

    private boolean wrotePosition(PositionWriter writer) {
        synchronized (positionLock) {
            return writer.wrotePosition;
        }
    }

    // What a generation that a resume or a start replaces still holds of the deletes of the id, for the generation
    // that replaces it to keep or give back. Every takeover of it that is neither kept for good nor given back, which
    // includes one a subscribe took at the call before a stop() made it register the subscription paused. The decision
    // is recorded on the takeover itself, so one that two generations hold is decided once, by whichever decides first,
    // see keepTakeOvers and giveBackPositionDelete.
    private List<TakeOver> stillTakenOver(InternalSubscription replaced) {
        synchronized (positionLock) {
            return Stream.concat(replaced.takenOverBefore.stream(), Stream.of(replaced.writer.takeOver))
                    .filter(takeOver -> !takeOver.counted.isEmpty() && !takeOver.kept && !takeOver.givenBack)
                    .toList();
        }
    }

    // Gives back what reserveInternalSubscription took when the dynamic start position threw, unless a pause, a stop(),
    // a cancel or a shutdown already moved or removed it. A resume puts back what it took out of the paused
    // subscriptions, so the subscription stays paused rather than being dropped from both maps. Either way the
    // generation that threw is retired. A subscription dropped here ends its read of where the feed was.
    //
    // The generation gives back what it took over only when it is taken out here. It then gives back its own takeover,
    // and a subscribe that is dropped also the one it took at the call. A replaced generation put back holds the rest.
    // Otherwise whatever moved the generation holds them all. A pause or a stop() keeps them with the paused
    // generation, a resume or a start then hands them to the generation that replaces it, see stillTakenOver, a cancel
    // gives them back, and a shutdown ends the wait for them.
    private void releaseReservation(Reservation reservation) {
        String subscriptionId = reservation.subscriptionId();
        @Nullable InternalSubscription replaced = reservation.replaced();
        final boolean removed;
        synchronized (this) {
            removed = runningSubscriptions.remove(subscriptionId, reservation.subscription());
            if (removed && replaced != null) {
                pausedSubscriptions.put(subscriptionId, replaced);
            }
            retire(subscriptionId, reservation.subscription());
        }
        if (!removed) {
            return;
        }
        InternalSubscription released = reservation.subscription();
        if (replaced == null) {
            endPresentRead(released);
            giveBackTakeOvers(subscriptionId, released);
        } else {
            giveBackPositionDelete(subscriptionId, released.writer.takeOver, released.writer);
        }
    }

    // A shutdown ends waitUntilStarted() of a subscription that had not started by then. One that started, or that was
    // refused, keeps that outcome, since what it already signalled comes first. The outcome reaches the handle on a
    // thread of its own, so a callback chained on it never runs on the stack of the start, resume or shutdown that
    // signalled it, and one that blocks holds up no other subscription, see HANDLE_OUTCOMES.
    private Mono<Void> untilStartedOrShutDown(Mono<Void> started) {
        return Mono.firstWithSignal(started, shutDown.asMono().then(Mono.error(SubscriptionModelShutdownException::new)))
                .publishOn(HANDLE_OUTCOMES);
    }

    // Reads events from the wrapped model's cold primitive, applies the action, then persists the position after each
    // event (per the config predicate) when persist is true. currentStartAt is advanced once the action completes, so
    // that pause/resume continues from the last delivered event rather than replaying or skipping. That is before the
    // position write, so a pause while that write runs does not resume from before an event whose action already ran.
    private Flux<Void> source(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action, AtomicReference<StartAt> currentStartAt, boolean persist,
                              PositionWriter writer, Sinks.Empty<Void> startedSink, Sinks.Empty<Void> heldSignal) {
        Function<CloudEvent, Mono<Void>> advancing = cloudEvent -> action.apply(cloudEvent)
                .doOnSuccess(unused -> currentStartAt.set(StartAt.checkpoint(getCheckpointOrThrowIAE(cloudEvent))));
        Function<CloudEvent, Mono<Void>> delivery = persist ? persistingAction(subscriptionId, writer, advancing) : advancing;
        // A generation retired while its start position was resolved never subscribes to the feed. The swap the
        // retiring call disposes cancels what is returned instead.
        return Flux.defer(() -> retired(writer)
                ? Flux.<Void>never()
                : subscription.subscribe(filter, startAt)
                // A generation retired by then has not started. What retired it ends its waitUntilStarted(), as for a
                // pause or a cancel before the feed was subscribed to
                .doOnSubscribe(__ -> {
                    if (keepTakeOversUnlessRetired(writer)) {
                        startedSink.tryEmitEmpty();
                        // The handle of the subscribe or resume that began this run reads it, and it may still wait
                        heldSignal.tryEmitEmpty();
                    }
                })
                .concatMap(delivery));
    }

    // Resolve the effective StartAt, mirroring the blocking DurableSubscriptionModel#generateStartAtPositionFrom:
    // the subscription-model default reads the last stored position (initializing it from the global position when
    // absent); a dynamic StartAt is resolved against this model's context and recursed, an empty result meaning "opt
    // out"; any concrete StartAt passes through unchanged.
    // positionNow is where the feed was when the subscription was registered, which is what a first run records when
    // nothing is stored.
    //
    // present is where the feed was at the call that registered the subscription, or that first started it, which
    // StartAt.now() begins from, see PresentRead. Null where nothing was taken, and StartAt.now() then opens the feed
    // where it is.
    //
    // storedAtTheCall is what storage held when the subscribe asked it, before reading where the feed is, and is read
    // in place of storage, so storage is asked once. Null where nothing asked, and storage is read here then.
    private Mono<StartAt> resolveStartAt(String subscriptionId, StartAt startAt, @Nullable Mono<Checkpoint> positionNow,
                                         @Nullable Mono<Checkpoint> positionAtRegistration, @Nullable PresentRead present,
                                         PositionWriter writer, @Nullable StoredAtTheCall storedAtTheCall) {
        if (startAt.isDefault()) {
            // A stored position always wins, so this only records one the first time a subscription runs. A
            // subscription registered on a stopped model brings the position it read then, which is earlier than now,
            // and nothing falls back to a fresh read behind it. That read either answered with a position or answered
            // with the reason it could not, and taking a second one here is the substitution that would skip whatever
            // was written while the subscription waited. There is no position to record then, and the wrapped model
            // applies a start position when it opens its feed rather than when it is handed one, so falling back to
            // now would begin wherever the feed had reached by then. Recording the position can be refused too, see
            // pinStartPosition below.
            //
            // A registration without positionAtRegistration takes what storage holds as it is. Its seed is positionNow
            // when this model drives the feed, read when the subscription was registered and so before the storage
            // read, and otherwise where the wrapped model is, read below once storage answered nothing.
            // pinStartPosition writes the seed on the condition that storage still holds nothing, where the storage
            // evaluates one, so a checkpoint stored after the storage read refuses the write there. One stored between
            // reading positionNow and the storage read is where the subscription starts, as one stored just before
            // the subscribe would be. A registration with positionAtRegistration is different, since it read the
            // position at registration, possibly long before this call, so whatever storage now holds may have been
            // written since, including by a checkpoint deleted and rewritten while this subscription waited to be
            // started. resolveFirstCheckpointRace reconciles the two by position instead of trusting storage.read()
            // blindly, when the storage can. Reading storage comes first and on its own, so a stored checkpoint still
            // governs exactly as it always has even when positionAtRegistration cannot be read or the storage cannot
            // compare, which the onErrorResume and defaultIfEmpty below both fall back to. See ADR 130 and #771.
            // The read the seed comes from is of the moment of the call, see capturePositionNow, so nothing waits for
            // it, and a position source that answers late still answers with where the feed was before the call
            // returned, as globalCheckpointAsOfNow() requires of the wrapped model. On a running model
            // that read asks storage first, so a stored checkpoint never waits for the wrapped model.
            //
            // Storage is read without waiting for a delete taken over, see readStoredPosition(String, TakeOver), and
            // answers the checkpoint the delete writes back where it holds nothing. Where the takeover wrote it back at
            // once, see takeOverPositionDelete, storage can answer the checkpoint the try is about to delete, or
            // nothing before the write back reaches the store. So holdStartPosition writes what was read, or the
            // checkpoint written back, before the subscription starts, and before resolveFirstCheckpointRace for a
            // registration with positionAtRegistration.
            TakeOver readAfter = storedAtTheCall != null ? storedAtTheCall.takeOver() : writer.takeOver;
            Mono<Checkpoint> stored = storedAtTheCall != null
                    ? storedAtTheCall.read().doOnNext(__ -> writer.checkpointGeneration.observedAs(storedAtTheCall.generation()))
                    : readStoredPosition(subscriptionId, readAfter);
            Mono<Checkpoint> held = readAfter.writtenBack == null ? stored
                    : stored.flatMap(checkpoint -> holdStartPosition(subscriptionId, checkpoint, readAfter, writer));
            final Mono<Checkpoint> startsFrom;
            if (positionAtRegistration != null) {
                Mono<Checkpoint> registered = warnWhileUnanswered(subscriptionId, positionAtRegistration);
                startsFrom = held
                        .flatMap(checkpointStored -> registered
                                .onErrorResume(__ -> Mono.empty())
                                .flatMap(checkpoint -> resolveFirstCheckpointRace(subscriptionId, writer, checkpoint))
                                .defaultIfEmpty(checkpointStored))
                        .switchIfEmpty(Mono.defer(() -> registered.flatMap(checkpoint -> pinStartPosition(subscriptionId, checkpoint, writer))));
            } else {
                Mono<Checkpoint> seed = positionNow != null ? positionNow
                        : warnWhileUnanswered(subscriptionId, positionOfTheWrappedModel(subscriptionId, asOfNow(subscriptionId).read()));
                startsFrom = held
                        .switchIfEmpty(Mono.defer(() -> seed.flatMap(checkpoint -> pinStartPosition(subscriptionId, checkpoint, writer))));
            }
            // A start from a checkpoint waits for the deletes taken over, whose write back is tried until it succeeds,
            // see writeBack. A start from the present records nothing, and opens the feed at once.
            Mono<StartAt> resolved = startsFrom
                    .flatMap(checkpoint -> readAfter.beforeStorage.thenReturn(checkpoint))
                    // Marked as read from storage, see startAtTheCall
                    .map(checkpoint -> GoverningCheckpoint.governing(StartAt.checkpoint(checkpoint), subscriptionId));
            // Empty here means nothing is stored and the position source answered nothing, which only the config
            // override lets through (capturePositionNow and the seed above refuse it otherwise). The original
            // default is what starts the subscription then, from wherever the feed is when it opens, with nothing
            // recorded, the loss window the override accepts.
            if (!config.startWhenNoStartPositionCanBeRecorded) {
                return resolved;
            }
            return resolved.defaultIfEmpty(startAt);
        } else if (startAt.isDynamic()) {
            // Asked after the call returned, on a new thread of this model's own, so a function that blocks holds up
            // neither the caller nor a subscription that a start or a resume begins after this subscription. What it
            // throws fails the handle, see startReserved, and an answer of StartAt.now() begins from where the feed was
            // at the call, see present. A dynamic StartAt can read storage to choose where to start, so during a
            // takeover whose write back has not ended it is asked only once storage holds again what each try of the
            // deletes taken over read, see TakeOver.restoredInStorage.
            TakeOver readAfter = storedAtTheCall != null ? storedAtTheCall.takeOver() : writer.takeOver;
            Mono<Void> restored = readAfter.restoringEnded ? Mono.empty() : readAfter.restoredInStorage;
            return restored.then(askOnItsOwnThread(subscriptionId, writer,
                    () -> askStartAt(subscriptionId, startAt, positionNow, positionAtRegistration, present, writer, storedAtTheCall)));
        } else if (startAt.isNow() && present != null) {
            // An empty answer means the wrapped model cannot tell where its feed was, and the feed then opens where it
            // is, as it did before this model read the moment at the call
            return Mono.fromRunnable(() -> readGenerationUnlessRecorded(subscriptionId, writer))
                    .then(untilPresentIsRead(present).map(read -> read.map(StartAt::checkpoint).orElse(startAt)));
        }
        return Mono.fromRunnable(() -> readGenerationUnlessRecorded(subscriptionId, writer)).thenReturn(startAt);
    }

    // An explicit start position chooses where to start without storage, which is read here only so the generation
    // stored at the call is recorded, and a first save after another node moved the checkpoint earlier is refused, see
    // CheckpointGeneration. A dynamic start position that answered with it recorded the generation already.
    private void readGenerationUnlessRecorded(String subscriptionId, PositionWriter writer) {
        if (writer.checkpointGeneration.current().isEmpty()) {
            readGenerationAtTheCall(subscriptionId, writer);
        }
    }

    // The feed opens without waiting for that read, on this model's feed and the wrapped model's alike, so a storage
    // that never answers holds up the saves and never the start, as before generations were kept. Storage is read on
    // a thread of this model's own from the call on, and the writes of the generation wait for that read, see
    // writePosition. Read once per generation.
    private void readGenerationAtTheCall(String subscriptionId, PositionWriter writer) {
        if (writer.generationAtTheCall != null) {
            return;
        }
        Mono<Void> read = readGeneration(subscriptionId, writer).subscribeOn(Schedulers.boundedElastic()).cache();
        writer.generationAtTheCall = read;
        read.subscribe();
    }

    // A read that fails records nothing, and the first save is then made as it was before generations were kept, so a
    // storage error never stops a start that reads storage for nothing else
    private Mono<Void> readGeneration(String subscriptionId, PositionWriter writer) {
        return Mono.defer(() -> storage.read(subscriptionId))
                .contextWrite(writer.checkpointGeneration::putIn)
                .then()
                .onErrorResume(e -> {
                    log.warn("Could not read the stored checkpoint generation of subscription {}. Its first checkpoint save is not refused should another node move the checkpoint earlier before it.",
                            subscriptionId, e);
                    return Mono.empty();
                });
    }

    // Asks on a new thread once no earlier call of this subscribe's start position runs, and tracks the call from
    // when the function is called until it returns or throws. A start that finds an earlier call waits for it with a
    // WARN, and then a WARN every STILL_WAITING_FOR_A_POSITION_READ_EVERY. A cancel, a pause, a stop or a shutdown
    // cancels the wait, and Reactor checks for that before the task runs. The check of retired right before the call
    // catches an end that comes after that check. A start that finds START_POSITION_CALLS_PER_ID calls of its id
    // outstanding starts no thread, and waits the same way until one of those calls returns or throws.
    private Mono<StartAt> askOnItsOwnThread(String subscriptionId, PositionWriter writer, Supplier<Mono<StartAt>> ask) {
        return Mono.defer(() -> {
            Sinks.Empty<Void> earlier = startPositionCalls.get(writer.subscribe);
            if (earlier != null) {
                return warnWhileAnEarlierCallRuns(subscriptionId, earlier.asMono()).then(askOnItsOwnThread(subscriptionId, writer, ask));
            }
            StartPositionCall counted = StartPositionCall.take(outstandingStartPositionCalls, startPositionCallReturned, subscriptionId);
            if (counted == null) {
                // Null when a counted call returned after take found none free, and the start then asks again at once
                Sinks.Empty<Void> returned = startPositionCallReturned.get(subscriptionId);
                Mono<Void> aCallReturned = returned == null ? Mono.empty() : returned.asMono();
                return warnWhileAnEarlierCallRuns(subscriptionId, aCallReturned).then(askOnItsOwnThread(subscriptionId, writer, ask));
            }
            return Mono.defer(() -> {
                        if (!counted.begin()) {
                            return Mono.<StartAt>never();
                        }
                        if (retired(writer)) {
                            counted.giveBack();
                            return Mono.<StartAt>never();
                        }
                        Sinks.Empty<Void> call = Sinks.empty();
                        if (startPositionCalls.putIfAbsent(writer.subscribe, call) != null) {
                            // Another start of the same subscribe put its call in startPositionCalls after the read above
                            counted.giveBack();
                            return askOnItsOwnThread(subscriptionId, writer, ask);
                        }
                        try {
                            return ask.get();
                        } catch (Throwable e) {
                            writer.startPositionThrew = true;
                            return Mono.error(e);
                        } finally {
                            // Before the wake-up, so a start that waited for this call finds it no longer counted
                            counted.giveBack();
                            startPositionCalls.remove(writer.subscribe, call);
                            call.tryEmitEmpty();
                        }
                    })
                    .subscribeOn(DYNAMIC_START_POSITIONS)
                    .doFinally(__ -> counted.giveBackUnlessBegun());
        });
    }

    private static Mono<Void> warnWhileAnEarlierCallRuns(String subscriptionId, Mono<Void> earlierCallReturned) {
        return Mono.defer(() -> {
            log.warn("Subscription {} waits for an earlier call of its start position to return. The start position is asked again once that call returns.", subscriptionId);
            Disposable warnings = Flux.interval(STILL_WAITING_FOR_A_POSITION_READ_EVERY, STILL_WAITING_FOR_A_POSITION_READ_EVERY)
                    .subscribe(tick -> log.warn("Subscription {} is still waiting for an earlier call of its start position to return, after {} seconds. The start position is asked again once that call returns.",
                            subscriptionId, (tick + 1) * STILL_WAITING_FOR_A_POSITION_READ_EVERY.toSeconds()));
            return earlierCallReturned.doFinally(__ -> warnings.dispose());
        });
    }

    // The function of a dynamic StartAt, and the position it answers resolved in turn. Not asked for a generation
    // already retired, and the swap the retiring call disposes cancels what is returned instead.
    private Mono<StartAt> askStartAt(String subscriptionId, StartAt startAt, @Nullable Mono<Checkpoint> positionNow,
                                     @Nullable Mono<Checkpoint> positionAtRegistration, @Nullable PresentRead present,
                                     PositionWriter writer, @Nullable StoredAtTheCall storedAtTheCall) {
        if (retired(writer)) {
            return Mono.never();
        }
        StartAt nextStartAt = startAt.get(new SubscriptionModelContext(ReactorDurableSubscriptionModel.class));
        if (nextStartAt == null) {
            return Mono.empty();
        }
        return resolveStartAt(subscriptionId, nextStartAt, positionNow, positionAtRegistration, present, writer, storedAtTheCall);
    }

    // Deferred, so storage is asked only when the read is subscribed to, which is never under the monitor
    private Mono<Checkpoint> readStoredPosition(String subscriptionId) {
        return Mono.defer(() -> storage.read(subscriptionId));
    }

    // What storage holds for the id once the position writes in flight and the deletes taken over have ended, read
    // without waiting for them. A try under way deletes nothing a takeover does not write back, and the position writes
    // of the next subscription wait for the write back. Where storage answers nothing, the read answers the checkpoint
    // that the newest position write in flight is writing, or else the one the takeover writes back. A position write
    // in flight that reaches the store after the read means the read answered an older checkpoint, and the events after
    // it are delivered again.
    private Mono<Checkpoint> readStoredPosition(String subscriptionId, TakeOver readAfter) {
        @Nullable Checkpoint restored = readAfter.restored;
        return restored == null ? readStoredPosition(subscriptionId) : readStoredPosition(subscriptionId).defaultIfEmpty(restored);
    }

    // For a subscribe that hands the subscription to the wrapped model, which reads where to start before it registers.
    // Refused while another subscription of the id waits to be handed over, since a pause or a resume kept for the
    // waiting subscription would never reach the new one, and while refusesSubscribeOf refuses it. Both before the
    // subscribe takes a delete of the id over, which can write a checkpoint back.
    // A subscribe its caller cancelled before this point gets no writer and registers nothing, see
    // CancellableRegistration. cancelled is asked under positionLock, where cancelSubscription(..) marks the writers
    // that still start.
    private @Nullable PositionWriter startingPositionWriter(String subscriptionId, BooleanSupplier cancelled) {
        PositionWriter writer = new PositionWriter();
        synchronized (positionLock) {
            if (returnsNullAsCancelled(cancelled)) {
                return null;
            }
            if (refusesSubscribeOf(subscriptionId) || keepsForAnotherWriter(subscriptionId, writer)) {
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
            positionWritersStarting.computeIfAbsent(subscriptionId, __ -> new HashSet<>()).add(writer);
        }
        return writer;
    }

    // Called under positionLock. Whether a pause, a resume, a stop or a start is kept for another subscription of the
    // id that still starts, see startDelegatedOnceRestored. A writer that a cancel overtook, or that was retired, no
    // longer starts.
    private boolean keepsForAnotherWriter(String subscriptionId, PositionWriter writer) {
        for (PositionWriter starting : positionWritersStarting.getOrDefault(subscriptionId, Set.of())) {
            if (starting != writer && startsStill(starting) && keepingFor(starting) != null) {
                return true;
            }
        }
        return false;
    }

    // Called under positionLock
    private static boolean startsStill(PositionWriter writer) {
        return !writer.retired && !writer.overtakenByCancel;
    }

    // Called under positionLock, for a subscription that would wait to be handed over. Whether this model still records
    // another subscription of the id that it handed over, that it is handing over or that waits to be handed over
    // itself, also one the wrapped model has dropped since. A retired writer doesn't count, nor does one still starting
    // that a cancel overtook. Checked here since the wrapped model would refuse a duplicate only at the hand-over, long
    // after the call. A subscription of the id that still reads where to start is refused at its own hand-over instead,
    // see keepsForAnotherWriter.
    private boolean holdsAnotherWriter(String subscriptionId, PositionWriter writer) {
        @Nullable PositionWriter registered = positionWriters.get(subscriptionId);
        if (registered != null && registered != writer && !registered.retired) {
            return true;
        }
        return handsOverAnotherWriter(subscriptionId, writer) || keepsForAnotherWriter(subscriptionId, writer);
    }

    // Called under positionLock. Whether the wrapped model takes a subscribe of the id for another subscription right
    // now, which a cancel or a shutdown hasn't ended.
    private boolean handsOverAnotherWriter(String subscriptionId, PositionWriter writer) {
        for (PositionWriter starting : positionWritersStarting.getOrDefault(subscriptionId, Set.of())) {
            if (starting != writer && startsStill(starting) && starting.handingOver != null) {
                return true;
            }
        }
        return false;
    }

    // Called under positionLock. A writer still registered under the id belongs to a generation the new writer
    // replaces, so it is retired here and starts no position write after this.
    private void registerWriter(String subscriptionId, PositionWriter writer) {
        PositionWriter replaced = positionWriters.put(subscriptionId, writer);
        if (replaced != null && replaced != writer) {
            replaced.retired = true;
        }
    }

    // Retires that generation and no other, so a subscribe of the same id that reserves right after keeps its writer
    private void retire(String subscriptionId, InternalSubscription generation) {
        synchronized (positionLock) {
            generation.writer.retired = true;
            positionWriters.remove(subscriptionId, generation.writer);
        }
    }

    // A save of the writer was refused by a newer stored checkpoint. A refusal by a later stored generation starts the
    // subscription again from the stored checkpoint, see startAgainAfterRefusal. For a refusal by a newer stored version,
    // retires that writer and no other, before the wrapped model ends the run, so its generation saves nothing more and
    // a subscribe of the id that reacts to the failure is not refused as a duplicate. Cancels its subscription in the wrapped model too, since a pause can have cancelled
    // the delivery the refusal fails, and the wrapped model would then keep the paused subscription and resume it with
    // an action that skips every event. A subscription of the id with another writer is left alone, see
    // cancelUnlessHandedOverAgain. Unless a hand-over of the id is under way, the cancel ends before the failure goes
    // on, so a subscribe that reacts to the failure is not refused while the cancel is in flight.
    //
    // Logs the refusal before the cancel, since the cancel can detach the wrapped model from the run before the failure
    // reaches it, and that model then logs nothing. When the cancel comes later, that model can also log the end of its
    // run.
    private void retireRefused(String subscriptionId, PositionWriter writer, NewerCheckpointRefusal refusal) {
        if (refusal.byGeneration) {
            startAgainAfterRefusal(subscriptionId, writer, refusal);
            return;
        }
        boolean removed;
        synchronized (positionLock) {
            writer.retired = true;
            removed = positionWriters.remove(subscriptionId, writer);
            if (removed) {
                delegatedSubscriptionIds.remove(subscriptionId);
            }
        }
        if (removed) {
            log.error("Delivery of subscription {} ends, since its checkpoint save was refused", subscriptionId, refusal);
            if (delegate != null) {
                cancelUnlessHandedOverAgain(delegate, subscriptionId, writer);
            }
        }
    }

    // A save of the writer was refused since another node moved the stored checkpoint earlier after the writer's
    // generation began, see CheckpointGeneration. The refused writer is retired, so a save its run still makes, of an
    // event or of a quiet position, writes nothing. While it is still the writer registered under the id, a fresh
    // writer takes its place in the same step, reads the checkpoint stored now under a generation of its own, and the
    // subscription starts again in the wrapped model from there, so the events after that checkpoint are delivered
    // again. A fresh writer and not the refused one with its generation read again, since the refused run's saves would
    // then pass. A refusal of the fresh writer's saves starts the subscription again in turn.
    //
    // From the refusal on, a pause, a resume, a stop or a start is kept as for startAgainInWrappedModel, and put in
    // place once the subscription is there again. A cancel, a subscribe that replaces the subscription after one, or a
    // shutdown retires the fresh writer, and nothing starts again then. A read that fails is tried again until it
    // succeeds or the fresh writer is retired.
    //
    // A generation this model drives itself starts again once its run has ended with the refusal, see
    // startsAgainAfterRefusal. A pause or a stop that came first keeps it paused, and its resume starts from the
    // checkpoint stored then.
    private void startAgainAfterRefusal(String subscriptionId, PositionWriter refused, NewerCheckpointRefusal refusal) {
        if (delegate == null) {
            synchronized (this) {
                synchronized (positionLock) {
                    refused.retired = true;
                    positionWriters.remove(subscriptionId, refused);
                }
                @Nullable InternalSubscription paused = pausedSubscriptions.get(subscriptionId);
                if (paused != null && paused.writer == refused) {
                    paused.currentStartAt.set(StartAt.subscriptionModelDefault());
                    log.warn("Checkpoint save of subscription {} was refused, since another node moved its checkpoint to an earlier position. The subscription resumes from the checkpoint stored then.",
                            subscriptionId, refusal);
                }
            }
            return;
        }
        final PositionWriter writer;
        final KeptLifecycle kept;
        final HandedOver handedOverWith;
        synchronized (positionLock) {
            boolean registered = positionWriters.get(subscriptionId) == refused && !refused.retired;
            refused.retired = true;
            @Nullable HandedOver refusedWith = refused.handedOverWith;
            if (!registered || refusedWith == null || shutdown) {
                return;
            }
            handedOverWith = refusedWith;
            writer = new PositionWriter();
            writer.subscribe = refused.subscribe;
            writer.takeOver = refused.takeOver;
            writer.takenOverBefore = refused.takenOverBefore;
            writer.handedOverWith = handedOverWith;
            writer.startsFromAStoredPosition = true;
            kept = new KeptLifecycle();
            kept.keeping = true;
            @Nullable KeptLifecycle refusedKept = keepingFor(refused);
            if (refusedKept != null) {
                kept.paused = refusedKept.paused;
            }
            writer.kept = kept;
            registerWriter(subscriptionId, writer);
        }
        log.warn("Checkpoint save of subscription {} was refused, since another node moved its checkpoint to an earlier position. The subscription starts again from the checkpoint stored now, and the events after it are delivered again.",
                subscriptionId, refusal);
        // A cancel of the id or a shutdown cancels the read, its retries and their delays, so a read that never answers
        // keeps nothing of the subscription running
        untilEnded(writer, Mono.defer(() -> storage.read(subscriptionId))
                .contextWrite(writer.checkpointGeneration::putIn)
                .retryWhen(Retry.from(retries -> retries.concatMap(retry -> {
                    // Read here, since Reactor reuses the signal once this returns
                    Throwable failure = retry.failure();
                    long failedAttempts = retry.totalRetries() + 1;
                    if (retired(writer)) {
                        return Mono.<Long>error(failure);
                    }
                    log.warn("Could not read the stored checkpoint of subscription {} to start it again from, on attempt {}. Trying again.", subscriptionId, failedAttempts, failure);
                    return Mono.delay(retryAfter(failedAttempts));
                }))))
                .switchIfEmpty(Mono.error(() -> new IllegalStateException("No checkpoint of subscription " + subscriptionId + " is stored to start it again from")))
                // A pause or a resume that passed to the wrapped model before the refusal has returned, so the state read
                // there is the one it asked for
                .flatMap(from -> noWrappedCallInFlight(subscriptionId).thenReturn(from))
                .flatMap(from -> startAgainInWrappedModel(delegate, subscriptionId, handedOverWith.filter(), from, actionWhileLive(writer, handedOverWith.action()), writer, kept))
                .subscribe(unused -> keepTakeOvers(writer), failure -> endStartAgainAfterRefusal(delegate, subscriptionId, writer, kept, failure));
    }

    // Ends a start again after a refusal that failed, as endUnsettled ends a start again from a recorded position. A
    // cancel or a shutdown that retired the fresh writer ended it, and there is nothing to log then. A shutdown cancels
    // nothing in the wrapped model, since a cancel there can delete the checkpoint it stores.
    private void endStartAgainAfterRefusal(SubscriptionModel delegate, String subscriptionId, PositionWriter writer, KeptLifecycle kept, Throwable failure) {
        final boolean registered;
        synchronized (positionLock) {
            writer.retired = true;
            registered = !shutdown && positionWriters.remove(subscriptionId, writer);
            if (registered) {
                delegatedSubscriptionIds.remove(subscriptionId);
            }
        }
        endKeptLifecycle(writer, kept, failure);
        if (registered) {
            log.error("Delivery of subscription {} ends, since it could not start again from its stored checkpoint after its checkpoint save was refused", subscriptionId, failure);
            cancelUnlessHandedOverAgain(delegate, subscriptionId, writer);
        }
    }

    // For a generation this model drives itself, once its run has ended with failure. A save refused for its generation,
    // see startAgainAfterRefusal, starts the subscription again under a generation of its own from the subscription-model
    // default, which reads the checkpoint stored now, as a resume of a subscription paused with it would. A pause, a
    // stop, a cancel or a shutdown that came first stands, and nothing starts here. Answers false for any other failure,
    // which ends the run.
    private boolean startsAgainAfterRefusal(String subscriptionId, InternalSubscription refused, Throwable failure) {
        if (!refusedForItsGeneration(failure)) {
            return false;
        }
        final Reservation reservation;
        synchronized (this) {
            if (shutdown || runningSubscriptions.get(subscriptionId) != refused) {
                return true;
            }
            runningSubscriptions.remove(subscriptionId);
            refused.currentStartAt.set(StartAt.subscriptionModelDefault());
            reservation = reserveToResume(subscriptionId, refused);
        }
        log.warn("Checkpoint save of subscription {} was refused, since another node moved its checkpoint to an earlier position. The subscription starts again from the checkpoint stored now, and the events after it are delivered again.",
                subscriptionId, failure);
        try {
            startReserved(reservation, null);
        } catch (RuntimeException | Error e) {
            // Keeps the subscription paused, from the checkpoint stored then, rather than dropped from both maps
            releaseReservation(reservation);
            log.error("Subscription {} could not start again after its checkpoint save was refused, so it stays paused", subscriptionId, e);
        }
        return true;
    }

    private static boolean refusedForItsGeneration(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof NewerCheckpointRefusal refusal) {
                return refusal.byGeneration;
            }
        }
        return false;
    }

    private boolean retired(PositionWriter writer) {
        synchronized (positionLock) {
            return writer.retired;
        }
    }

    private void positionWriterNoLongerStarting(String subscriptionId, PositionWriter writer) {
        synchronized (positionLock) {
            Set<PositionWriter> starting = positionWritersStarting.get(subscriptionId);
            if (starting != null && starting.remove(writer) && starting.isEmpty()) {
                positionWritersStarting.remove(subscriptionId);
            }
        }
        // The hand-over has read the moment by now, or never will
        @Nullable Moment present = writer.present;
        if (present != null) {
            present.unread();
        }
    }

    // Answers whenRetired without writing once the writer is retired or a cancel overtook it. Otherwise the write starts
    // here, once what the writer's takeover of a delete of the id holds its writes for has ended, and is tracked until
    // it ends. A storage can apply a
    // write after its caller stopped waiting, so the write is subscribed here rather than by the caller, and disposing
    // the cancelled subscription does not end the tracking early. It is subscribed after the lock is released, since a
    // storage that blocks while subscribing would otherwise hold up every subscription.
    private <T> Mono<T> writePosition(String subscriptionId, PositionWriter writer, Checkpoint writing, Supplier<Mono<T>> write, Mono<T> whenRetired) {
        return writePosition(subscriptionId, writer, writing, write, whenRetired, true);
    }

    // resolveFirstCheckpointRace answers nothing when it cannot compare the two positions and wrote nothing, unlike a
    // save, where an empty answer does not say whether the store applied it
    private Mono<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, PositionWriter writer, Checkpoint candidate) {
        return writePosition(subscriptionId, writer, candidate, () -> storage.resolveFirstCheckpointRace(subscriptionId, candidate), Mono.just(candidate), false);
    }

    private <T> Mono<T> writePosition(String subscriptionId, PositionWriter writer, Checkpoint writing, Supplier<Mono<T>> write, Mono<T> whenRetired,
                                      boolean emptyMayHaveWritten) {
        return writePosition(subscriptionId, writer, writing, write, whenRetired, emptyMayHaveWritten, () -> false);
    }

    // superseded is asked under the lock that registers the write, and answers whenRetired without writing when true
    private <T> Mono<T> writePosition(String subscriptionId, PositionWriter writer, Checkpoint writing, Supplier<Mono<T>> write, Mono<T> whenRetired,
                                      boolean emptyMayHaveWritten, BooleanSupplier superseded) {
        return writer.takeOver.beforeStorage
                .then(Mono.defer(() -> {
                    @Nullable Mono<Void> generationAtTheCall = writer.generationAtTheCall;
                    return generationAtTheCall == null ? Mono.<Void>empty() : generationAtTheCall;
                }))
                .then(reservePositionWrite(subscriptionId, writer, writing, write, whenRetired, emptyMayHaveWritten, superseded));
    }

    private <T> Mono<T> reservePositionWrite(String subscriptionId, PositionWriter writer, Checkpoint writing, Supplier<Mono<T>> write, Mono<T> whenRetired,
                                             boolean emptyMayHaveWritten, BooleanSupplier superseded) {
        return Mono.defer(() -> {
            Sinks.Empty<Void> ended = Sinks.empty();
            Mono<Void> writeEnded = ended.asMono();
            synchronized (positionLock) {
                // An overtaken writer belongs to a subscription that a cancel ended, so what it would write is a
                // position of a subscription that no longer exists
                if (writer.retired || writer.overtakenByCancel || superseded.getAsBoolean()) {
                    return whenRetired;
                }
                // A write an earlier generation of the id started can still reach the store after this write, and
                // replace it with an older position or with events this generation has passed. So this write starts
                // once those have ended, and checks again, since a writer that isn't retired yet can start another,
                // see ADR 192. Reading the stored position doesn't wait for them, so a generation that read while one
                // was held starts from the older position and can deliver the events after it again, as ADR 59 allows.
                @Nullable Mono<Void> earlier = writesOfOtherWriters(subscriptionId, writer);
                if (earlier != null) {
                    return earlier.onErrorComplete().then(reservePositionWrite(subscriptionId, writer, writing, write, whenRetired, emptyMayHaveWritten, superseded));
                }
                // A resolveFirstCheckpointRace that answers nothing wrote nothing, so until it answers a delete
                // waits for it, and a takeover doesn't start from its candidate, see takeOverPositionDelete. Once it
                // answers, storage holds what it answered.
                positionWritesInFlight.computeIfAbsent(subscriptionId, __ -> new LinkedHashMap<>())
                        .put(writeEnded, new WriteInFlight(emptyMayHaveWritten ? Optional.of(writing) : Optional.empty(), writer));
            }
            Mono<T> started = Mono.defer(write)
                    // Made under the generation the writer began from, and records the one the write answered with,
                    // since the subscribe below gives the write none of its caller's context, see CheckpointGeneration
                    .contextWrite(writer.checkpointGeneration::putIn)
                    // Before the write counts as ended, so whoever waits for that end reads it
                    .doOnSuccess(answer -> {
                        if (answer != null || emptyMayHaveWritten) {
                            List<Runnable> afterLock = new ArrayList<>();
                            synchronized (positionLock) {
                                writer.wrotePosition = true;
                                keepTakeOvers(writer, afterLock);
                            }
                            afterLock.forEach(Runnable::run);
                        }
                    })
                    .doFinally(__ -> {
                        positionWriteEnded(subscriptionId, writeEnded);
                        ended.tryEmitEmpty();
                    })
                    .cache();
            // A failed write reaches the caller through started, and only its end matters here
            started.subscribe(unused -> {
            }, throwable -> {
            });
            return started;
        });
    }

    // Called under positionLock. When the position writes in flight for the id that writer did not start have all
    // ended, or null when there are none
    private @Nullable Mono<Void> writesOfOtherWriters(String subscriptionId, PositionWriter writer) {
        @Nullable SequencedMap<Mono<Void>, WriteInFlight> inFlight = positionWritesInFlight.get(subscriptionId);
        if (inFlight == null) {
            return null;
        }
        List<Mono<Void>> others = inFlight.entrySet().stream().filter(write -> write.getValue().writer() != writer).map(Map.Entry::getKey).toList();
        return others.isEmpty() ? null : Mono.when(others);
    }

    // A position write in flight, with the checkpoint it writes, and the writer that started it
    private record WriteInFlight(Optional<Checkpoint> writing, PositionWriter writer) {
    }

    private void positionWriteEnded(String subscriptionId, Mono<Void> writeEnded) {
        synchronized (positionLock) {
            @Nullable SequencedMap<Mono<Void>, WriteInFlight> inFlight = positionWritesInFlight.get(subscriptionId);
            if (inFlight != null && inFlight.remove(writeEnded) != null && inFlight.isEmpty()) {
                positionWritesInFlight.remove(subscriptionId);
            }
        }
    }

    // Writes the start position read after a takeover that wrote a checkpoint back at once, at the version of the
    // position writes, so neither the try of the delete nor the write back removes or replaces it. A refusal means a
    // checkpoint at a higher version is stored, and the subscription starts from that one.
    private Mono<Checkpoint> holdStartPosition(String subscriptionId, Checkpoint read, TakeOver readAfter, PositionWriter writer) {
        CheckpointWriteCondition condition = requireNonNull(readAfter.writeCondition, "writeCondition");
        return writePosition(subscriptionId, writer, read, () -> storage.save(subscriptionId, read, condition), Mono.just(read))
                .switchIfEmpty(Mono.error(() -> new IllegalStateException("Checkpoint storage " + storage.getClass().getName() +
                                                                           " answered nothing when asked to write " + read.asString() +
                                                                           " as the start position of subscription " + subscriptionId +
                                                                           ", instead of the checkpoint it wrote. Nothing here can show it " +
                                                                           "was written, and a delete of the id still under way could remove " +
                                                                           "what storage holds, so the subscription is refused. Answer with " +
                                                                           "the checkpoint that was written, which is what " +
                                                                           "CheckpointStorage.save(..) returns it for.")))
                .onErrorResume(CheckpointWriteConditionNotFulfilledException.class,
                        refused -> readStoredPosition(subscriptionId).switchIfEmpty(Mono.error(refused)));
    }

    // The read above found nothing, so this is the first position recorded for this subscription id, and the write
    // is conditional on that still being true when it reaches storage. A refused write therefore means a checkpoint
    // arrived between the read and the write, written where this model cannot order it against the position it read,
    // unless storage.resolveFirstCheckpointRace can order it after all. That position is read before the storage read,
    // at the subscribe for a subscription handed to the wrapped model, and at registration when this model drives the
    // feed. A subscription registered while the model was stopped keeps it as positionAtRegistration,
    // and resolveStartAt reconciles that one separately, against whatever storage.read() finds, since this method is
    // never reached for it when something is already stored. See ADR 130 and #771.
    private Mono<Checkpoint> pinStartPosition(String subscriptionId, Checkpoint positionRead, PositionWriter writer) {
        return recordFirstPosition(subscriptionId, positionRead, writer)
                .switchIfEmpty(Mono.error(() -> storageAnsweredNothingAboutItsOwnWrite(subscriptionId, positionRead)));
    }

    private Mono<Checkpoint> recordFirstPosition(String subscriptionId, Checkpoint positionRead, PositionWriter writer) {
        if (!storage.evaluatesWriteConditionsFor(subscriptionId)) {
            // Nothing here can make a storage that writes unconditionally do otherwise, so two nodes recording a first
            // position at the same moment would race. Refused before anything is written, the way a lost race is,
            // unless the config accepts that loss. A write that succeeds is not attempted again, so this warns once per
            // subscription
            if (!config.startWhenFirstPositionCanBeOverwritten) {
                return Mono.error(() -> firstPositionCanBeOverwritten(subscriptionId));
            }
            log.warn("Checkpoint storage {} does not evaluate write conditions for subscription {}, so the first " +
                     "position recorded for it is written unconditionally. Two nodes recording a first position " +
                     "for this subscription at the same moment can then lose the events between the two positions. " +
                     "Answer true from evaluatesWriteConditionsFor(String) on a storage that does evaluate " +
                     "ifAbsent(), or use one of the storages Occurrent ships, to close that.",
                    storage.getClass().getName(), subscriptionId);
            return writePosition(subscriptionId, writer, positionRead, () -> storage.save(subscriptionId, positionRead), Mono.just(positionRead));
        }
        return writePosition(subscriptionId, writer, positionRead, () -> storage.save(subscriptionId, positionRead, CheckpointWriteCondition.ifAbsent()), Mono.just(positionRead))
                .onErrorResume(CheckpointWriteConditionNotFulfilledException.class,
                        // Asked first, because a storage able to compare the two settles this by position instead of
                        // by write order, with no exception either way. Falls through to the older, narrower rule
                        // only when the storage answers empty, meaning it cannot make that comparison.
                        __ -> resolveFirstCheckpointRace(subscriptionId, writer, positionRead)
                                .switchIfEmpty(Mono.defer(() -> refuseUnlessTheStoredPositionIsTheOneRead(subscriptionId, positionRead))));
    }

    // save is documented to hand the checkpoint back for chaining, so a storage that answers nothing has told this
    // model neither that the position was recorded nor that it was not. Refused, because the alternative is starting
    // from wherever the feed has reached and skipping whatever a recorded position would have kept.
    private IllegalStateException storageAnsweredNothingAboutItsOwnWrite(String subscriptionId, Checkpoint positionRead) {
        return new IllegalStateException("Checkpoint storage " + storage.getClass().getName() + " answered nothing when " +
                                         "asked to record " + positionRead.asString() + " as the first position for " +
                                         "subscription " + subscriptionId + ", instead of the checkpoint it wrote. " +
                                         "Nothing here can show the position was recorded, and starting the subscription " +
                                         "anyway would begin wherever the feed has reached, so the registration is " +
                                         "refused. Answer with the checkpoint that was written, which is what " +
                                         "CheckpointStorage.save(..) returns it for.");
    }

    // Reading it back answers the only question that settles the registration, whether it holds the position this
    // one read. Anything else is refused rather than started from a position this registration never read, which
    // would skip whatever lies between the two. onErrorMap sits on the read, upstream of the comparison, so it
    // cannot re-wrap the refusals below it.
    private Mono<Checkpoint> refuseUnlessTheStoredPositionIsTheOneRead(String subscriptionId, Checkpoint positionRead) {
        return readStoredPosition(subscriptionId)
                .onErrorMap(throwable -> StartPositionAlreadyPinnedException
                        .readingTheStoredPositionBackFailed(subscriptionId, positionRead, throwable))
                .flatMap(stored -> positionRead.asString().equals(stored.asString())
                        ? Mono.just(stored)
                        : Mono.error(() -> new StartPositionAlreadyPinnedException(subscriptionId, positionRead, stored)))
                .switchIfEmpty(Mono.error(() -> StartPositionAlreadyPinnedException
                        .readingTheStoredPositionBackFoundNothing(subscriptionId, positionRead)));
    }

    /**
     * Pause a subscription.
     * <p>
     * When this model drives the subscription itself, a pause ends a subscription that is still resolving its start
     * position, in the same way that {@link #cancelSubscription(String)} does, except that its checkpoint stays stored
     * and the subscription stays paused. The
     * {@link Subscription#waitUntilStarted()} it returned fails with {@link java.util.concurrent.CancellationException},
     * and resuming it returns a new {@link Subscription} to wait on. When this model hands subscriptions to a wrapped
     * model that manages named subscriptions, that model pauses it. Until that model has returned, a subscribe of the id
     * throws {@link DuplicateSubscriptionIdException}, as {@link #cancelSubscription(String)} describes.
     * <p>
     * Such a subscription can start again in the wrapped model from an earlier position, when the position recorded for
     * it is earlier than the one it was first handed. A pause made meanwhile is kept, and the subscription delivers no
     * event until it is resumed. So is a pause made while a subscription waits to be handed to the wrapped model, and
     * the wrapped model gets the pause once it has the subscription. A subscription waits for that when it starts from
     * the subscription-model default, until its start position is read, and when its {@code subscribe(..)} with a
     * dynamic start position came while a cancel of the id still deleted the checkpoint. Until then the
     * subscription is paused while the wrapped model is stopped, as such a model registers a subscription made while
     * it is stopped. If the subscription is already paused, the pause throws
     * {@link SubscriptionNotRunningException}.
     */
    @Override
    public void pauseSubscription(String subscriptionId) {
        if (delegate != null) {
            // Like every call this model forwards to the wrapped model, made without the monitor, which the wrapped
            // model does not need and a slow wrapped model would otherwise hold for every other id
            passOrKeep(delegate, subscriptionId, true);
            return;
        }
        pauseInternalSubscription(subscriptionId);
    }

    // Passes a pause or a resume to the wrapped model, or keeps the state asked for while startAgainInWrappedModel
    // starts the subscription there again. A call that passes is counted against every subscription of the id that can
    // still start again, from the mark of its hand-over on, so a start again that begins meanwhile reads the state of
    // the wrapped model only once the call has returned. It is a call decided too, see wrappedCallDecided, so a cancel
    // of the id made meanwhile completes only once it has returned.
    private @Nullable Subscription passOrKeep(SubscriptionModel delegate, String subscriptionId, boolean pause) {
        final List<KeptLifecycle> passing = new ArrayList<>();
        final @Nullable KeptLifecycle keeping = keepingOrCountPassing(subscriptionId, passing);
        if (keeping != null) {
            return keep(delegate, subscriptionId, keeping, pause);
        }
        try {
            return pass(delegate, subscriptionId, pause);
        } finally {
            passEnded(subscriptionId, passing);
        }
    }

    // The state kept while startAgainInWrappedModel starts the subscription again, or null when a call passes to the
    // wrapped model, counted against what passing gets, until passEnded
    private @Nullable KeptLifecycle keepingOrCountPassing(String subscriptionId, List<KeptLifecycle> passing) {
        synchronized (positionLock) {
            @Nullable KeptLifecycle keeping = keeping(subscriptionId);
            if (keeping == null) {
                countPassing(subscriptionId, passing);
                wrappedCallDecided(subscriptionId);
            }
            return keeping;
        }
    }

    private void passEnded(String subscriptionId, List<KeptLifecycle> passing) {
        wrappedCallEnded(subscriptionId);
        passing.forEach(this::passed);
    }

    // Called under positionLock. Counts a call that passes to the wrapped model against each subscription of the id
    // that can still start again, registered or still being handed over, and adds them to passing.
    private void countPassing(String subscriptionId, List<KeptLifecycle> passing) {
        Set<PositionWriter> writers = new HashSet<>(positionWritersStarting.getOrDefault(subscriptionId, Set.of()));
        @Nullable PositionWriter registered = positionWriters.get(subscriptionId);
        if (registered != null) {
            writers.add(registered);
        }
        for (PositionWriter writer : writers) {
            @Nullable KeptLifecycle kept = writer.kept;
            if (kept != null && !kept.keeping) {
                kept.passing++;
                passing.add(kept);
            }
        }
    }

    private static @Nullable Subscription pass(SubscriptionModel delegate, String subscriptionId, boolean pause) {
        if (pause) {
            delegate.pauseSubscription(subscriptionId);
            return null;
        }
        return delegate.resumeSubscription(subscriptionId);
    }

    // Keeps the state asked for, refused as the wrapped model would refuse it when it is the state kept already. Until
    // a call asks for one, or startAgainInWrappedModel has read it, that state is the one the wrapped model has, or the
    // one it would register the subscription in, see pausedOnceHeld. A resume returns a handle that ends once the
    // wrapped model has the state kept.
    private @Nullable Subscription keep(SubscriptionModel delegate, String subscriptionId, KeptLifecycle kept, boolean pause) {
        final @Nullable Boolean known;
        synchronized (positionLock) {
            known = kept.paused;
        }
        boolean wrappedPaused = known == null && pausedOnceHeld(delegate, subscriptionId);
        final boolean ended;
        Sinks.@Nullable Empty<Void> unpaused = null;
        synchronized (positionLock) {
            ended = !kept.keeping;
            if (ended) {
                wrappedCallDecided(subscriptionId);
            } else {
                boolean paused = kept.paused != null ? kept.paused : wrappedPaused;
                if (pause && paused) {
                    throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
                } else if (!pause && !paused) {
                    throw new SubscriptionAlreadyRunningException(subscriptionId);
                }
                unpaused = kept.ask(pause);
                kept.askedByACall = true;
            }
        }
        if (ended) {
            // The wrapped model has the subscription again, and the state kept until then
            try {
                return pass(delegate, subscriptionId, pause);
            } finally {
                wrappedCallEnded(subscriptionId);
            }
        }
        if (unpaused != null) {
            unpaused.tryEmitEmpty();
        }
        return pause ? null : new ReactorDurableSubscription(subscriptionId, untilStartedOrShutDown(kept.applied.asMono()));
    }

    private void pauseInternalSubscription(String subscriptionId) {
        final @Nullable InternalSubscription internalSubscription;
        synchronized (this) {
            if (shutdown) {
                throw new SubscriptionModelShutdownException(ReactorDurableSubscriptionModel.class.getSimpleName() + " is shutdown");
            }
            requireKnown(subscriptionId);
            if (isPaused(subscriptionId)) {
                throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
            } else if (!isRunning(subscriptionId)) {
                throw new SubscriptionNotRunningException(subscriptionId);
            }
            internalSubscription = runningSubscriptions.remove(subscriptionId);
            if (internalSubscription != null) {
                pausedSubscriptions.put(subscriptionId, internalSubscription);
                retire(subscriptionId, internalSubscription);
            }
        }
        // After the monitor is released, since disposing cancels the subscription to the wrapped model's feed
        if (internalSubscription != null) {
            pausedBeforeStarting(subscriptionId, internalSubscription);
        }
    }

    // Called after the monitor is released for a generation that a pause or a stop retired under it. Like
    // endBeforeItStarted, it also ends the handle of the call that began the run when that one still waits. A start of
    // this model gives the run a generation of its own, and that handle would otherwise wait for good.
    private static void pausedBeforeStarting(String subscriptionId, InternalSubscription paused) {
        paused.disposable.dispose();
        endBeforeItStarted(paused, new CancellationException("Subscription " + subscriptionId + " was paused before it started"));
    }

    /**
     * Start a subscription that was registered while this model was stopped, or resume one that was paused.
     * <p>
     * A subscription whose position could not be read when it was registered is refused here rather than started, and
     * the refusal is signalled on the returned {@link Subscription#waitUntilStarted()}. Such a subscription is dropped
     * from this model, so asking again answers with {@link UnknownSubscriptionException} and getting it back means
     * registering it again.
     * <p>
     * Where this model drives the subscription itself, a {@link StartAt#dynamic(java.util.function.Supplier) dynamic}
     * start position is asked on a thread of this model's own, and this call returns before it answers. What it throws
     * fails the returned {@link Subscription#waitUntilStarted()}, is logged at {@code ERROR} and keeps the subscription
     * paused, so it can be resumed again.
     * <p>
     * A resume of a subscription that is starting again in a wrapped model, or that waits to be handed to it, as
     * {@link #pauseSubscription(String)} describes, is kept when the subscription is paused, and the returned
     * {@link Subscription#waitUntilStarted()} ends once the wrapped model runs it.
     * Otherwise this model passes the resume to that wrapped model, and until that model has returned, a subscribe of
     * the id throws {@link DuplicateSubscriptionIdException}, as {@link #cancelSubscription(String)} describes.
     *
     * @throws UnknownSubscriptionException        If this model has no such subscription.
     * @throws SubscriptionAlreadyRunningException If the subscription is already running.
     */
    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        if (delegate != null) {
            return requireNonNull(passOrKeep(delegate, subscriptionId, false));
        }
        return resumeInternalSubscription(subscriptionId);
    }

    private Subscription resumeInternalSubscription(String subscriptionId) {
        final Reservation reservation;
        synchronized (this) {
            if (shutdown) {
                throw new SubscriptionModelShutdownException(ReactorDurableSubscriptionModel.class.getSimpleName() + " is shutdown");
            }
            requireKnown(subscriptionId);
            if (isRunning(subscriptionId)) {
                throw new SubscriptionAlreadyRunningException(subscriptionId);
            }
            InternalSubscription paused = pausedSubscriptions.remove(subscriptionId);
            if (paused == null) {
                throw new SubscriptionNotRunningException(subscriptionId);
            }
            running = true;
            reservation = reserveToResume(subscriptionId, paused);
        }
        try {
            return startReserved(reservation, null);
        } catch (Throwable e) {
            // A start that throws keeps the subscription paused rather than dropped from both maps
            releaseReservation(reservation);
            throw e;
        }
    }

    // Reuses the same currentStartAt reference so resume continues from the position of the last event delivered
    // before the subscription was paused, rather than replaying (or skipping) from the original StartAt.
    // The paused generation is retired here too, which stops a position read that its own start has not begun yet.
    private Reservation reserveToResume(String subscriptionId, InternalSubscription paused) {
        retire(subscriptionId, paused);
        return reserveInternalSubscription(subscriptionId, paused.filter, paused.currentStartAt, paused.action, paused.positionNow, paused.positionAtRegistration,
                paused.present, paused, paused.readsAbandoned, stillTakenOver(paused));
    }

    /**
     * Cancel a subscription. Its action is not called for any further event, and its persisted checkpoint is deleted.
     * <p>
     * A call of the action that is already running when this is called is not waited for, by this method or by the
     * returned {@link Mono}, so it can still be running after the {@code Mono} completes. No checkpoint is written for
     * the event it handles. Since the checkpoint is deleted, a later subscribe of the id delivers that event again only
     * when its own start position begins before it. Waiting for the call would let one action that never ends hold up
     * the cancel.
     * <p>
     * The cancel takes effect when this method is called, whether or not anything subscribes to the returned {@link
     * Mono}. The {@code Mono} completes once the checkpoint is deleted, or, where a subscribe of the same id took the
     * delete over, as described below, and, when this model wraps a model that manages named subscriptions, once that
     * model's own cancel has completed, see below for a subscribe that model is taking meanwhile. A delete that fails
     * is tried again until it succeeds, a subscribe of the id takes it over or the model is shut down. The wait before
     * a try starts at 100 milliseconds and about doubles after each failure, never past 5 seconds, with some
     * randomness so that deletes failing together are not tried again together. Until then, the {@code Mono} doesn't
     * complete. It fails with the error of the last try when a shutdown stopped the tries. It fails earlier only when
     * that model's cancel fails, with that error, and the delete is still tried again after that. Once it completes with no subscribe of the id taking the
     * delete over, the store holds no checkpoint that the cancelled subscription wrote, so a later subscribe of the
     * same id does not resume from where the cancelled one got to, in this process or after a restart. The delete runs
     * after every checkpoint write the cancelled subscription had already started, and a write it had not started by
     * then never runs.
     * <p>
     * Wait for the returned {@code Mono} before subscribing the same id again, to start it clean. A subscribe of the id
     * in this process that comes before the delete is taken out, which happens before the returned {@code Mono}
     * completes, takes the delete over. Where this model drives the subscription itself and is stopped at the
     * subscribe, or a pause of the subscription or a {@code stop()} comes before the subscribe has taken the delete
     * over, the {@link #start(boolean)} or {@link #resumeSubscription(String)} that runs the subscription takes it over
     * instead, if the delete has not been taken out by then. The delete then makes no further try, and the call
     * that took it over writes back the checkpoint a try of the delete read. That includes a try that already deleted
     * it, and a try that failed after the storage applied it, so the store holds what it held before the cancel. The
     * subscription starts as it would with no delete running, from the checkpoint of the cancelled subscription. A
     * subscription from the subscription-model default then resumes from that checkpoint.
     * <p>
     * A {@link StartAt#dynamic(java.util.function.Supplier) dynamic} start position is asked on the thread that calls
     * {@code subscribe(..)} when this model hands the subscription to a wrapped model that manages named
     * subscriptions, as with no delete running. When this model drives the subscription itself, it is asked on a thread
     * of this model's own after {@code subscribe(..)}, {@link #resumeSubscription(String)} or {@link #start(boolean)}
     * returned, as with no delete running. When a checkpoint the delete removed or is about to remove
     * waits to be written back, the call returns without asking it, on any thread. It is asked on a thread of this
     * model's own once storage holds the checkpoint of the cancelled subscription again, so a function that reads the
     * checkpoint itself, as {@code ResumeStartPositions.replayThenResume(..)} does, resumes from it too. What it throws
     * there is logged at {@code ERROR}. It fails {@link Subscription#waitUntilStarted()} of the subscription that
     * {@code subscribe(..)} returned, and keeps a subscription that a resume or a start began paused, as it does with
     * no delete running. A cancel of the id or a {@link #shutdown()} ends the wait without asking the
     * function, and the subscription doesn't start. So do a pause of the id and a {@link #stop()} when this model
     * drives the subscription itself. A write back that fails is tried again, see below, and the function is asked
     * once one succeeds. When this model hands the subscription to a wrapped model that manages named subscriptions,
     * a {@code subscribe(..)} of the id throws {@link DuplicateSubscriptionIdException} at the call from the moment
     * the subscription starts to wait until that model has it and the state kept for it, or until the subscription
     * ends before then, see below. That includes the time the function runs, and for a function that answers
     * {@link StartAt#now()}, the read of where the feed was, which has no time limit.
     * <p>
     * When a subscribe, a resume or a start of the id fails once it has taken the delete over, that call no longer
     * needs the checkpoint. The same goes for a subscription that took the delete over and ends before it started
     * without writing a checkpoint, as one whose dynamic start position throws, or whose start position cannot be
     * read, does. The delete then goes ahead and removes the checkpoint, unless a subscription of the id that
     * took it over has started or written a checkpoint, another subscription of the id is starting or registered by
     * then, a later cancel of the id has started a delete of its own, or the model is shut down. A subscription that a
     * pause ended before it started keeps the delete taken over until it is resumed, and when the resumed one ends that
     * way, the delete goes ahead on the same terms. With a storage that evaluates no condition on a delete, the
     * checkpoint a try under way read is then not written back, when the call failed or the subscription ended before
     * that try ended.
     * <p>
     * So the returned {@code Mono} waits, once the tries and the write back have ended, until every subscribe, resume
     * or start that took the delete over has failed, or its subscription has ended before it started, started, or
     * written a checkpoint. It waits the same way for every other one that took a delete of the id over before the
     * last of those had, whichever order they end in, also one that took over only the delete of a later cancel of the
     * id. It then waits until each delete that goes ahead in place of the
     * cancel's delete has ended, which is a new delete, or the delete of a later cancel of the id when there is one by
     * then. Once it has completed, no delete of the id that this cancel started or that goes ahead in its place is
     * still running, and the checkpoint is deleted unless a subscription of the id started or wrote a checkpoint,
     * another subscription of the id was starting or registered when the last of those calls failed or ended, or the
     * model was shut down. Where a new delete has to go ahead and the checkpoint storage throws when asked whether it
     * evaluates a condition on a delete, the {@code Mono} fails with an {@link IllegalStateException} instead, since
     * the checkpoint may still be stored.
     * Where this model drives the subscription itself, a subscription that took the delete, or such a later delete,
     * over and that a pause or a stop set aside before it started holds the {@code Mono} up until it is resumed or
     * started, cancelled, or the
     * model is shut down. A shutdown ends that wait, and the {@code Mono} then fails with
     * {@link SubscriptionModelShutdownException}. While the {@code Mono} waits for a subscribe, a resume or a start
     * that took the delete over, a warning naming the id is logged every 10 seconds.
     * <p>
     * When this model hands subscriptions to a wrapped model that manages named subscriptions, a {@code subscribe(..)}
     * of an id throws {@link DuplicateSubscriptionIdException} at the call
     * <ul>
     * <li>for a subscribe that doesn't wait for a write back, while that model has a subscription of the id or is
     * taking one, which that model refuses itself,</li>
     * <li>for a subscribe that would wait for a write back, while this model still records a subscription of the id
     * that it handed over or is handing over. The record ends when this model cancels that subscription, when it
     * can't record where that subscription starts, when its hand-over or a start again of it fails, when a later
     * subscription of the id replaces it, and at {@link #shutdown()}. It stays when that model fails or drops the
     * subscription by itself, as it does after an error there, also when that error fails
     * {@link Subscription#waitUntilStarted()},</li>
     * <li>while a subscription of the id waits for a write back, from the moment it starts to wait until that model
     * has it and the state kept for it, or until it ends before then, since a pause or a resume kept for it would not
     * reach a second subscription of the id,</li>
     * <li>while this model starts a subscription of the id again in that model from an earlier position, see below,
     * until that model has it again with the state asked for meanwhile,</li>
     * <li>while a cancel, a pause or a resume that this model sent that model for the id has not ended, see below.</li>
     * </ul>
     * A subscribe that waits for a write back is checked again before it is handed over, and that model checks it at
     * the hand-over. A refusal there fails its {@link Subscription#waitUntilStarted()} with {@link
     * DuplicateSubscriptionIdException} and is logged at {@code ERROR}, since the call has returned. That can happen
     * when that model has a subscription of the id that this model doesn't record, as after a cancel that failed there.
     * In every other case this model accepts the subscribe, also while another subscribe of the id still reads where to
     * start, and hands both to that model. {@code ReactorMongoSubscriptionModel} refuses a subscribe of an id it has,
     * so it throws {@link DuplicateSubscriptionIdException} for the one of the two that reaches it second.
     * <p>
     * A wrapped model that manages named subscriptions cancels, pauses and resumes by id, so a call this model sends it
     * for one subscription reaches whichever subscription of the id that model holds when the call runs. While a
     * cancel, a pause or a resume that this model sent it for the id has not ended, a subscribe of the id throws
     * {@link DuplicateSubscriptionIdException}, also after this method has been called. These calls are
     * <ul>
     * <li>the cancel this method sends,</li>
     * <li>a pause or a resume made on this model, which it passes to that model,</li>
     * <li>the cancel that ends a subscription handed to that model that a cancel, a shutdown or a failure ended before
     * it started,</li>
     * <li>for a subscription started again there from an earlier position, see below, the cancel before the second
     * subscribe, and the pause or the resume that gives the subscription the state asked for meanwhile.</li>
     * </ul>
     * A pause or a resume ends when that model returns or throws. A cancel ends when that model throws, or when the
     * {@code Mono} it returned completes or fails. The returned {@code Mono} completes or fails only once none of these
     * calls is under way for the id, so a subscribe made after that is not refused for this reason. A call that model
     * never ends keeps a subscribe of the id refused and the returned {@code Mono} from completing. A subscribe from the
     * subscription-model default that was made before such a call and still waits to be handed over is not refused for
     * it. Unless a cancel of the id or a shutdown ends that subscribe, it waits at the hand-over until the call has
     * ended, see the class documentation.
     * <p>
     * How long the subscription waits for the delete depends on the storage. One that evaluates a condition on a
     * delete, see {@link CheckpointStorage#evaluatesDeleteConditions()}, deletes on the condition that the stored
     * version is not above the one each try read just before. The subscribe writes the checkpoint back at once, at the
     * version after that one, so the try under way deletes nothing, or what it deleted is back. The subscription writes
     * its own checkpoints at once too, at the version after the write back, so neither the try nor the write back
     * removes or replaces them. Neither the delivery of an event, a checkpoint write nor the subscribe waits for the
     * try or the write back then. A dynamic start position is asked once the write back has ended, see above.
     * <p>
     * A read of storage can then answer the checkpoint the try is about to delete, or nothing once the try deleted it
     * and before the write back reached the storage. So a subscription from the subscription-model default writes the
     * checkpoint it read, or the one written back when it read nothing, at the version of its own checkpoints before it
     * starts. A subscription registered while the model was stopped writes it the same way before {@link
     * CheckpointStorage#resolveFirstCheckpointRace(String, Checkpoint)} compares it with where the feed was at
     * registration. When that write is refused, storage holds a checkpoint at a higher version, and the subscription
     * reads storage again and starts from that one. When it fails, the subscription fails to start, as it would on a
     * failed read of storage. A write back that fails is logged at {@code WARN} and tried again after a delay that
     * about doubles, as a try of the delete is. The tries end once it succeeds, once every call that took the delete
     * over has given it back, which a cancel of the id does, or once the model is shut down. A pause or a stop does not
     * end them, since a resume or a start begins from what they write. When the model hands the subscription to a wrapped model that manages named subscriptions, that
     * write runs after this {@code subscribe(..)} has returned, and an event that model delivers before the write has
     * ended waits for it. A refused write keeps that subscription at the position it was handed, which can make it
     * handle events again that the checkpoint stored covers.
     * <p>
     * With any other storage, nothing stops the try under way from deleting what is stored, so the checkpoint is
     * written back after that try ends. The subscribe does not wait for it. It reads storage at the call, and when a
     * try has already deleted the checkpoint, it starts from the checkpoint that try read. The subscription writes a
     * checkpoint only once the write back has ended, and a resume or a start of the id that comes before then takes the
     * delete over too. A write back that fails is tried again as above, so the first checkpoint write, and a
     * subscription that starts from a checkpoint, wait until one succeeds.
     * <p>
     * With either storage, that read does not wait for the checkpoint writes the delete runs after. When storage holds
     * nothing, the subscription starts from the checkpoint the newest of those writes is writing, and with none of them
     * from where the feed is at the call, as it does with no delete running. A write that reaches the store after the
     * read makes the subscription start from an earlier checkpoint than the last one the cancelled subscription
     * wrote, so it handles those events again. The subscription writes a checkpoint only once those writes have ended.
     * When this model drives the feed itself, a subscription that starts from a checkpoint opens the feed once they
     * have ended, and with any other storage once the write back has ended too. One that starts from where the feed is
     * opens it at the call. When the model hands the subscription to a wrapped model that manages named subscriptions,
     * that model gets the position read at the call, and an event it delivers before the position is recorded waits for
     * that. When storage records an earlier position for the id than the one read, as
     * {@link CheckpointStorage#resolveFirstCheckpointRace(String, Checkpoint)} can answer, the subscription is
     * cancelled in that model and subscribed there again from the earlier position, so it handles the events between
     * the two. When the position cannot be recorded, or that second subscribe fails, the subscription is cancelled in
     * that model, and its {@link Subscription#waitUntilStarted()} fails with the error, since this
     * {@code subscribe(..)} has returned by then.
     * <p>
     * With either storage, a subscription from the subscription-model default has its start position stored before it
     * handles an event, so once it has handled one, the next subscription from the subscription-model default resumes
     * from that start position or a later checkpoint, after a restart too. Should the process end before then, the
     * storage can hold no checkpoint for the id. With a storage that evaluates no condition on a delete, that includes
     * a process that ends after a try deleted the checkpoint and before the write back reached the storage. The cancel
     * has then taken effect and the subscribe has not, as the class documentation describes, so the next subscribe of
     * the id starts as a new subscription, from where the feed is then.
     * <p>
     * This cancel ends every subscription of the id that it finds, including one that has not started yet since it is
     * still resolving its start position. Such a subscription writes no checkpoint once this is called. A step toward
     * starting it that passed its last check before this was called can still begin after this returns, since none of
     * these steps runs under a lock this method takes, and this method does not wait for a function the caller supplied
     * or for the wrapped model. The steps are resolving its dynamic start position, reading the checkpoint, subscribing
     * to the feed and handing it to a wrapped model that manages named subscriptions. Each runs to its end, and this
     * model discards its result. Its {@link Subscription#waitUntilStarted()} fails with {@link
     * java.util.concurrent.CancellationException}, unless the subscription had started by then. When this model drives
     * the subscription itself, it finds a subscribe as soon as that subscribe has taken the id, before the start
     * position is resolved. When this model hands the subscription to such a wrapped model, it finds a subscribe before
     * that subscribe reads where to start, so one still reading and one that model is taking are both ended. The
     * subscription that model makes while this runs is cancelled there once that model has taken it, and the returned
     * {@code Mono} completes only after that. When that cancel fails, the subscription can still be in that model, so
     * the returned {@code Mono} fails with that error. Either way, this model does not run the action of a subscription
     * this ends for an event that model delivers after this returns.
     * <p>
     * Neither the delete nor its tries has a time limit. The delete waits for the checkpoint writes it runs after,
     * however long the storage takes to answer them, and its tries go on until one succeeds, a subscribe of the id
     * takes the delete over, or the model is shut down. A storage that does not answer those writes holds up the checkpoint writes of a
     * subscription of the same id, and its start from a checkpoint or the events a wrapped model delivers to it, until
     * it answers, until the id is cancelled again or until the model is shut down. So does one that evaluates no
     * condition on a delete and does not answer the try under way or the write of the checkpoint back. With either
     * storage, a write back that never answers holds up the start of a subscription of the id with a dynamic start
     * position, see above, until one of the calls that end that wait comes, and no call waits for it. With a storage that
     * evaluates a condition on a delete, no other subscription waits for it. With either storage, the delete of a later
     * cancel of the id runs only once the write back answers, so that cancel's {@code Mono} does not complete until
     * then or until the model is shut down.
     * <p>
     * The returned {@code Mono} is cached, and each subscriber is told that it ended on a new thread whose name starts
     * with {@code occurrent-reactor-durable-cancel-outcome-}, a virtual thread on Java 24 and later and a platform
     * daemon thread on Java 21 to 23. So a callback of it can wait for {@link Subscription#waitUntilStarted()} of the
     * same id to fail, and a caller that blocks on it from a Reactor {@code boundedElastic} thread gets its answer. Each
     * failed try of the delete is also logged as a warning, whether or not anything subscribes to the {@code Mono}.
     * <p>
     * When a shutdown stopped the tries, the subscription stays cancelled and the checkpoint stays stored, so call this
     * again once a model runs. Do the same after a restart when the process ended before the {@code Mono} completed.
     * It deletes the checkpoint for an id this model has never subscribed to.
     *
     * @param subscriptionId The subscription id to cancel
     * @return A {@code Mono} that completes once the delete has ended, every subscribe, resume or start that took it
     * over has failed, ended, started or written a checkpoint, and a delete that goes ahead in its place has ended, see
     * above, and no call this model sent a wrapped model that manages named subscriptions for the id is under way
     */
    @Override
    public Mono<Void> cancelSubscription(String subscriptionId) {
        final Mono<Void> delete;
        final Mono<Void> wrappedModelCancelled;
        if (delegate != null) {
            List<Mono<Void>> handOversEnded = new ArrayList<>();
            // Decided before the subscription is retired, so a subscribe of the id that comes once this model no longer
            // has the subscription is refused until the wrapped model's cancel has ended
            synchronized (positionLock) {
                wrappedCallDecided(subscriptionId);
                // In the same step, so a subscribe of the id waiting to be handed over is ended by this cancel and not
                // refused as a duplicate of the call decided above. deleteStoredCheckpoint marks them again and ends
                // their wait.
                positionWritersStarting.getOrDefault(subscriptionId, Set.of()).forEach(writer -> writer.overtakenByCancel = true);
            }
            boolean called = false;
            try {
                // Installed before the wrapped model is asked, so a subscribe of the id still reading where to start
                // is ended, and one the wrapped model is taking right now is ended too, once it has cancelled the
                // subscription there itself
                delete = deleteStoredCheckpoint(subscriptionId, handOversEnded);
                try {
                    Mono<Void> cancelled = delegate.cancelSubscription(subscriptionId);
                    // Subscribed here and cached, so the wrapped model cancels even when nothing subscribes to what
                    // this returns, and a wrapped model whose Mono does nothing until subscribed is not cancelled twice
                    wrappedModelCancelled = endsWithTheCall(subscriptionId, cancelled).cache();
                    called = true;
                    wrappedModelCancelled.subscribe(unused -> {
                    }, throwable -> log.warn("Could not cancel subscription {} in the wrapped model {}. That model may still hold the subscription, though this model no longer runs its action.",
                            subscriptionId, delegate.getClass().getName(), throwable));
                } finally {
                    // Started even when the wrapped model throws, since the checkpoint is deleted whatever that model
                    // answers
                    startDelete(subscriptionId, delete);
                }
            } finally {
                if (!called) {
                    wrappedCallEnded(subscriptionId);
                }
            }
            // Waits for the calls to the wrapped model of the id in flight once the rest has ended, also when it failed,
            // so a subscribe of the id made after this completes is not refused for one of them
            return completedApart(Mono.when(wrappedModelCancelled, delete, Mono.when(handOversEnded))
                    .onErrorResume(failure -> noWrappedCallInFlight(subscriptionId).then(Mono.error(failure)))
                    .then(Mono.defer(() -> noWrappedCallInFlight(subscriptionId)))
                    .cache());
        } else {
            final @Nullable InternalSubscription runningSubscription;
            final @Nullable InternalSubscription pausedSubscription;
            synchronized (this) {
                runningSubscription = runningSubscriptions.remove(subscriptionId);
                // A paused subscription can hold a position read that is still in flight, which shutdown already disposes.
                pausedSubscription = pausedSubscriptions.remove(subscriptionId);
                // Under the monitor, so it retires the generations removed above and not the one a subscribe of the
                // same id reserves right after
                if (runningSubscription != null) {
                    retire(subscriptionId, runningSubscription);
                }
                if (pausedSubscription != null) {
                    retire(subscriptionId, pausedSubscription);
                }
                delete = deleteStoredCheckpoint(subscriptionId, new ArrayList<>());
            }
            // Outside the monitor, since disposing cancels the subscription to the wrapped model's feed and starting the
            // delete calls the storage. The writers are retired already, so nothing the subscription delivers until it
            // is disposed writes a position, and no step toward starting it begins.
            List<InternalSubscription> cancelledGenerations = Stream.of(runningSubscription, pausedSubscription).filter(Objects::nonNull).toList();
            try {
                try {
                    for (InternalSubscription cancelled : cancelledGenerations) {
                        try {
                            startPositionCalls.remove(cancelled.writer.subscribe);
                            cancelled.disposable.dispose();
                            // After the dispose, so the generation it cancelled does not hear of the read ending
                            cancelled.readsAbandoned.tryEmitError(cancelledBeforeItStarted(subscriptionId));
                            endPresentRead(cancelled);
                        } finally {
                            // Whatever the steps above throw, so no cancel of the id waits for this generation's
                            // takeovers. Before the delete of this cancel starts, so that delete is the latest of the
                            // id and goes ahead in place of the deletes given back here, see decideDelete.
                            giveBackTakeOvers(subscriptionId, cancelled);
                        }
                    }
                } finally {
                    // Also after a throw above, since an earlier cancel of the id can wait for this delete to end in
                    // place of its own. The writers are retired already, so no position write starts meanwhile.
                    startDelete(subscriptionId, delete);
                }
            } finally {
                // Told once the delete has started, so an earlier cancel of the id, which can end only with that
                // delete, ends whatever a callback of the waiter does
                cancelledGenerations.forEach(cancelled -> endBeforeItStarted(cancelled, cancelledBeforeItStarted(subscriptionId)));
            }
            wrappedModelCancelled = Mono.empty();
        }
        return completedApart(Mono.when(wrappedModelCancelled, delete).cache());
    }

    // A cancel can end on a thread that gives a delete back or runs one, and that thread may still owe a waiter of the
    // id its start failure. Heard on a thread of its own, so a callback of the cancel that waits for that failure does
    // not hold the thread that tells it
    private static Mono<Void> completedApart(Mono<Void> cancelled) {
        return cancelled.publishOn(CANCEL_OUTCOMES);
    }

    // Started by startDelete rather than by whoever subscribes to the result, so the delete runs even when nobody waits
    // for it. Runs after the position writes already in flight and after an earlier delete of the id, since either
    // ending after this delete would leave a position stored. It is put in the map in the same step that retires the
    // writer, and completes only once it is taken out and what a takeover of it writes has ended, so a later delete of
    // the id never runs before that write.
    // Adds what completes once each hand-over of the id to the wrapped model under way has ended to handOversEnded.
    private Mono<Void> deleteStoredCheckpoint(String subscriptionId, List<Mono<Void>> handOversEnded) {
        // A cancel that comes after the shutdown still tries the delete once, and one that came before it tries no more
        // once the shutdown has come
        boolean requestedAfterShutdown = shutdown;
        // Asked before the lock is taken, which is never held while calling the storage
        boolean conditional = storage.evaluatesDeleteConditions() && storage.evaluatesWriteConditionsFor(subscriptionId);
        final PositionDelete delete;
        final List<PositionWriter> overtaken = new ArrayList<>();
        final @Nullable PositionWriter cancelled;
        synchronized (positionLock) {
            cancelled = positionWriters.remove(subscriptionId);
            if (cancelled != null) {
                cancelled.retired = true;
                startPositionCalls.remove(cancelled.subscribe);
                // Ends a read of the checkpoint to start again from after a refusal, see startAgainAfterRefusal. A
                // subscribe that is still starting is overtaken below as well, and its second emit fails quietly.
                cancelled.overtakenByCancel = true;
                overtaken.add(cancelled);
                // A subscription handed to the wrapped model that is being started there again, see
                // startAgainInWrappedModel
                Sinks.@Nullable Empty<Void> handingOver = cancelled.handingOver;
                if (handingOver != null) {
                    handOversEnded.add(handingOver.asMono());
                }
            }
            // A subscribe still reading where to start or being handed over is ended at its next check
            positionWritersStarting.getOrDefault(subscriptionId, Set.of()).forEach(writer -> {
                writer.overtakenByCancel = true;
                startPositionCalls.remove(writer.subscribe);
                overtaken.add(writer);
                Sinks.@Nullable Empty<Void> handingOver = writer.handingOver;
                if (handingOver != null) {
                    handOversEnded.add(handingOver.asMono());
                }
            });
            delegatedSubscriptionIds.remove(subscriptionId);
            Mono<Void> writesInFlight = Mono.when(new ArrayList<>(positionWritesInFlight.getOrDefault(subscriptionId, new LinkedHashMap<>()).sequencedKeySet()));
            delete = new PositionDelete(writesInFlight, conditional, positionDeletes.get(subscriptionId), null);
            positionDeletes.put(subscriptionId, delete);
        }
        // Outside the lock, since what waits on it cancels a read in the wrapped model
        overtaken.forEach(writer -> writer.overtaken.tryEmitError(new OvertakenByCancel(subscriptionId)));
        // A subscription handed to the wrapped model no longer counts against the deletes it took over. This delete
        // is the latest of the id and has not started, so they only stop counting it, see giveBackPositionDelete.
        // A generation this model drives gives them back in cancelSubscription.
        if (cancelled != null && delegate != null) {
            giveBackPositionDelete(subscriptionId, cancelled.takeOver, null);
        }
        return runPositionDelete(subscriptionId, delete, requestedAfterShutdown);
    }

    private Mono<Void> runPositionDelete(String subscriptionId, PositionDelete delete, boolean requestedAfterShutdown) {
        // No time limit on either wait. A write this stopped waiting for could still reach the store after the delete,
        // and a delete this stopped waiting for could still remove what the next subscription of the id wrote. A
        // shutdown ends the wait of a delete requested before it, which then makes no try at all.
        @Nullable PositionDelete earlier = delete.earlier;
        @Nullable Mono<Void> runsAfter = delete.runsAfter;
        Mono<Void> endedFirst = Mono.when(delete.writesInFlight, runsAfter != null ? runsAfter : earlier == null ? Mono.empty() : earlier.ended.asMono());
        Mono<Void> tries = (requestedAfterShutdown ? endedFirst : Mono.firstWithSignal(endedFirst, shutDown.asMono()))
                .then(Mono.defer(() -> deleteUntilItSucceeds(subscriptionId, delete, requestedAfterShutdown)));
        // Taken out before the caller hears of the end, so a subscribe made once the cancel completed finds no delete. A
        // delete taken over is taken out only once what the takeover writes has ended, so a subscribe, a resume or a
        // start of the id that comes meanwhile takes it over too, and reads and writes as the takeover lets it, and a
        // later delete of the id runs after that write. A takeover write that fails is tried again, and fails neither
        // the subscription nor the cancel, see writeBack.
        Mono<Void> writtenBack = Mono.defer(() -> {
                    beforeADeleteIsRetired.run();
                    final @Nullable Mono<Void> takeOver;
                    synchronized (positionLock) {
                        takeOver = delete.takeOver;
                        if (takeOver == null) {
                            retireDelete(subscriptionId, delete);
                        }
                    }
                    return takeOver == null ? Mono.<Void>empty() : takeOver.onErrorResume(__ -> Mono.empty()).then(Mono.fromRunnable(() -> {
                        synchronized (positionLock) {
                            retireDelete(subscriptionId, delete);
                        }
                    }));
                })
                .doFinally(__ -> delete.writtenBack.tryEmitEmpty());
        return tries.then(writtenBack).onErrorResume(failure -> writtenBack.then(Mono.error(failure)))
                // Before the wait below. A delete only ever waits there for a delete made after it, and only for the
                // write back or the end of a delete made before it, so no two deletes wait for each other.
                .doFinally(__ -> delete.ended.tryEmitEmpty())
                .then(onceDecided(subscriptionId, delete))
                .doOnSuccess(__ -> delete.finished.tryEmitEmpty())
                .doOnError(delete.finished::tryEmitError)
                .cache();
    }

    // Ends once every call that took the delete over has given it back or kept it for good, see keepTakeOvers, and
    // once each delete that giveBackPositionDelete named as going ahead in place of it has ended. The delete is
    // retired by then, so no call takes it over any more. A give back names the delete that goes ahead in the step
    // that decides it, under positionLock, and what is named while this waits for an earlier one is waited for once
    // that has ended, so the Mono of the cancel that started the delete never completes while a delete that goes ahead
    // in its place runs. A shutdown ends the wait for the calls, with SubscriptionModelShutdownException, since what a
    // takeover wrote back can then still be stored. While it waits for the calls it logs a WARN every
    // STILL_WAITING_FOR_A_POSITION_READ_EVERY.
    private Mono<Void> onceDecided(String subscriptionId, PositionDelete delete) {
        return Mono.defer(() -> {
            final Mono<Void> next;
            synchronized (positionLock) {
                @Nullable Mono<Void> inPlaceOfThis = delete.goneAhead;
                @Nullable DeleteDecision decision = delete.decision;
                if (decision != null && decision.undecided > 0) {
                    next = warnWhileUndecided(subscriptionId, Mono.firstWithSignal(decision.decided.asMono(), shutDown.asMono().then(Mono.<Void>error(SubscriptionModelShutdownException::new))))
                            .then(onceDecided(subscriptionId, delete));
                } else if (inPlaceOfThis != null) {
                    delete.goneAhead = null;
                    next = inPlaceOfThis.then(onceDecided(subscriptionId, delete));
                } else {
                    delete.isEnding = true;
                    next = Mono.empty();
                }
            }
            return next;
        });
    }

    // undecided, with a WARN every STILL_WAITING_FOR_A_POSITION_READ_EVERY until it ends, or until a shutdown fails it
    private static Mono<Void> warnWhileUndecided(String subscriptionId, Mono<Void> undecided) {
        return Mono.defer(() -> {
            Disposable warnings = Flux.interval(STILL_WAITING_FOR_A_POSITION_READ_EVERY, STILL_WAITING_FOR_A_POSITION_READ_EVERY)
                    .subscribe(tick -> log.warn("The cancel of subscription {} is still waiting, after {} seconds, for a subscribe, a resume or a start of the id that took its delete over and has neither started nor written a checkpoint. One that a pause or a stop() set aside holds the wait until it is resumed, started or cancelled.",
                            subscriptionId, (tick + 1) * STILL_WAITING_FOR_A_POSITION_READ_EVERY.toSeconds()));
            return undecided.doFinally(__ -> warnings.dispose());
        });
    }

    // Called under positionLock, for a takeover that is given back or kept for good. Answers the decision of the id
    // when this was the last takeover counted in it that had not decided, taken out of deleteDecisions, so a takeover
    // made from here on counts in a new one, and null otherwise.
    private @Nullable DeleteDecision countDecided(TakeOver takeOver) {
        DeleteDecision decision = requireNonNull(takeOver.decision, "a takeover that counted a delete counts in a decision");
        decision.undecided--;
        if (decision.undecided > 0) {
            return null;
        }
        deleteDecisions.remove(decision.subscriptionId, decision);
        return decision;
    }

    // A generation keeps the deletes of the id it took over for good once it subscribed to the feed before it was
    // retired, see keepTakeOversUnlessRetired, or wrote a position, also one that ends after it was retired, and keeps
    // those the generations before it in its run took over with them, see takenOverBefore. A subscription handed to
    // the wrapped model keeps them once it is registered there and recorded what it starts from, see endUnsettled.
    // From then on a give back of them changes nothing unless a delete of the id made after them is the latest, as a
    // cancel of the id makes one, or the model is shut down, and neither lets a delete go ahead in their place, see
    // giveBackPositionDelete. So the cancel that started them no longer waits for that call, see onceDecided.
    private void keepTakeOvers(PositionWriter writer) {
        List<Runnable> afterLock = new ArrayList<>();
        synchronized (positionLock) {
            keepTakeOvers(writer, afterLock);
        }
        afterLock.forEach(Runnable::run);
    }

    // As keepTakeOvers, for a generation this model drives that subscribed to the feed, unless it was retired by then.
    // What retired it gives back what it took over, or the generation stays paused with it until a resume or a start
    // hands it to the generation that replaces it, see stillTakenOver, which then keeps it once that one subscribes.
    // Answers whether the generation was still live, and so counts as started.
    private boolean keepTakeOversUnlessRetired(PositionWriter writer) {
        List<Runnable> afterLock = new ArrayList<>();
        final boolean live;
        synchronized (positionLock) {
            live = !writer.retired;
            if (live) {
                keepTakeOvers(writer, afterLock);
            }
        }
        afterLock.forEach(Runnable::run);
        return live;
    }

    // Called under positionLock. Adds what to run once the lock is released to afterLock. A keep that makes the
    // decision makes it as a give-back does, see decideDelete, so nothing goes ahead while the subscription that kept
    // is registered or starting or kept the newest delete counted. A writer retired while its write was in flight keeps here too, and
    // the newest delete then still needs one in its place. The condition is the one the newest delete was made with,
    // since the storage is never asked under the lock.
    private void keepTakeOvers(PositionWriter writer, List<Runnable> afterLock) {
        Stream.concat(writer.takenOverBefore.stream(), Stream.of(writer.takeOver)).forEach(takeOver -> {
            if (!takeOver.counted.isEmpty() && !takeOver.givenBack && !takeOver.kept) {
                takeOver.kept = true;
                @Nullable DeleteDecision decision = countDecided(takeOver);
                if (decision != null) {
                    String subscriptionId = decision.subscriptionId;
                    PositionDelete newest = requireNonNull(decision.newest, "a decision counts at least one delete");
                    @Nullable Mono<Void> goneAhead = decideDelete(subscriptionId, decision, positionDeletes.get(subscriptionId), newest.conditional, null);
                    afterLock.add(decision.decided::tryEmitEmpty);
                    if (goneAhead != null) {
                        afterLock.add(() -> startDelete(subscriptionId, goneAhead));
                    }
                }
            }
        });
    }

    // Called under positionLock. Takes the delete out, after which a subscription of the id that starts no longer takes
    // it over, and nothing is written back for it, also where a later delete of the id still runs after it.
    private void retireDelete(String subscriptionId, PositionDelete delete) {
        positionDeletes.remove(subscriptionId, delete);
        delete.retired = true;
        delete.earlier = null;
    }

    // A delete that fails has not removed the checkpoint, and a subscribe after it would resume from it, so it is tried
    // again until it succeeds or a subscription of the id takes it over. Otherwise only a shutdown stops that, after
    // which nothing in this process reads the checkpoint. It ends the wait before the next try at once, and the flag it
    // sets is read right before each try, so a try that has not read it by then never calls the storage. A try that
    // read it just before runs to its end, as one already under way does. The error of the last try ends the delete.
    // One that never tried ends with the last error of the delete it ran after, or with
    // SubscriptionModelShutdownException when there is none.
    private Mono<Void> deleteUntilItSucceeds(String subscriptionId, PositionDelete delete, boolean requestedAfterShutdown) {
        Mono<Void> attempt = Mono.defer(() -> shutdown && !requestedAfterShutdown
                        ? Mono.<Void>error(stoppedBeforeItsTurn(delete))
                        : tryDelete(subscriptionId, delete))
                .doOnError(delete.lastFailure::set);
        return attempt.retryWhen(Retry.from(retries -> retries.concatMap(retry -> {
            // Read here, since Reactor reuses the signal once this returns
            Throwable failure = retry.failure();
            long failedAttempts = retry.totalRetries() + 1;
            if (shutdown) {
                return Mono.error(failure);
            }
            log.warn("Failed to delete the stored checkpoint of cancelled subscription {} on attempt {}. Trying again. Until a delete succeeds, a subscribe of the id can still resume from that checkpoint.",
                    subscriptionId, failedAttempts, failure);
            // A takeover ends the wait too, and the next try then makes none
            return Mono.firstWithSignal(Mono.delay(retryAfter(failedAttempts)), delete.takenOverSignal.asMono().then(Mono.just(0L)),
                    shutDown.asMono().then(Mono.<Long>error(failure)));
        })));
    }

    // One try, which deletes nothing once a subscription of the id has taken the delete over. It reads the stored
    // checkpoint first, so a takeover while it runs knows what to write back. Where the delete is conditional, the try
    // also reads the version and deletes on the condition that the version is not above the one it read, so that
    // write can go at a higher version while the try runs. A refusal means that write came first, and ends the delete
    // as a success does. Otherwise the takeover writes the checkpoint back once the try has ended.
    //
    // Each try records the generation of what it read, and is written back under it. A conditional delete is made under
    // the generation the first try read, see PositionDelete.fenceOfTheFirstTry, so a try after a failed one removes
    // nothing another node moved earlier during the backoff. So neither the delete nor the write back removes or
    // replaces a checkpoint another node moved earlier after the cancel read it, see CheckpointGeneration. That refusal
    // ends the delete as a success does too. A try of its own, since a try whose read answers after a takeover deletes
    // nothing and must not change what the write back of an earlier try is made under.
    private Mono<Void> tryDelete(String subscriptionId, PositionDelete delete) {
        if (!delete.conditional) {
            return Mono.defer(() -> {
                if (takenOver(delete)) {
                    return Mono.<Void>empty();
                }
                CheckpointGeneration tried = new CheckpointGeneration();
                return storage.read(subscriptionId)
                        .map(Optional::of)
                        .defaultIfEmpty(Optional.empty())
                        .flatMap(stored -> deleteUnlessTakenOver(delete, stored.orElse(null), Long.MAX_VALUE, tried, () -> storage.delete(subscriptionId)))
                        .contextWrite(tried::putIn);
            });
        }
        return Mono.defer(() -> {
            if (takenOver(delete)) {
                return Mono.<Void>empty();
            }
            CheckpointGeneration tried = new CheckpointGeneration();
            return storage.writeVersion(subscriptionId)
                    .map(OptionalLong::of)
                    .defaultIfEmpty(OptionalLong.empty())
                    .flatMap(version -> storage.read(subscriptionId)
                            .flatMap(stored -> deleteUnlessTakenOver(delete, stored, version.orElse(0), tried,
                                    () -> storage.delete(subscriptionId, CheckpointWriteCondition.notOlderThan(version.orElse(0)))
                                            .contextWrite(delete.fenceOfTheFirstTry(tried)::putIn)
                                            .onErrorResume(e -> e instanceof CheckpointWriteConditionNotFulfilledException || e instanceof NewerCheckpointRefusal,
                                                    __ -> Mono.empty()))))
                    .contextWrite(tried::putIn);
        });
    }

    // Marks the try under way, with the checkpoint, its generation and the version it read, in the same step that
    // checks for a takeover, so a takeover that comes after it knows what to write back and one that came before stops
    // it. The checkpoint and its generation are kept until the delete is retired, also once the try has ended and when
    // a later try reads nothing, since an earlier try can have removed it, so a takeover in any phase writes back what
    // was stored before the cancel. The version is the highest a try read, so a write back goes above the condition of
    // every try.
    //
    // The try stops counting as under way before its end goes on to what follows, so whatever its end sets off,
    // retiring the delete and starting a later delete of the id among them, finds no try under way.
    private Mono<Void> deleteUnlessTakenOver(PositionDelete delete, @Nullable Checkpoint stored, long version, CheckpointGeneration tried,
                                             Supplier<Mono<Void>> deleting) {
        return Mono.defer(() -> {
            Sinks.Empty<Void> underWay = Sinks.empty();
            synchronized (positionLock) {
                if (delete.isTakenOver) {
                    return Mono.<Void>empty();
                }
                delete.tryUnderWay = underWay;
                if (stored != null) {
                    delete.storedWhenTried = stored;
                    delete.generationWhenTried.observedAs(tried);
                }
                delete.versionWhenTried = Math.max(delete.versionWhenTried, version);
            }
            Runnable ended = () -> {
                synchronized (positionLock) {
                    if (delete.tryUnderWay == underWay) {
                        delete.tryUnderWay = null;
                    }
                }
                underWay.tryEmitEmpty();
            };
            return Mono.defer(deleting).doOnTerminate(ended).doOnCancel(ended);
        });
    }

    private boolean takenOver(PositionDelete delete) {
        synchronized (positionLock) {
            return delete.isTakenOver;
        }
    }

    // A subscription of the id that starts before a delete a cancel started has ended takes that delete over, and so
    // every earlier delete of the id it runs after. A delete taken over makes no further try, and completes once the
    // try under way and what this writes have ended. This writes back the checkpoint a try of the delete read, so
    // storage holds what it held before the cancel, as a start position resolved at the call expects.
    //
    // Where the delete is conditional, the write back goes at once, at the version after the one the try read, so the
    // try is refused or the checkpoint it deleted is back, and no read or write of the subscription waits for the try
    // or for the write back. The position writes of the subscription go at the version after the write back, so neither
    // the try nor the write back removes or replaces them. A read of storage can still answer the checkpoint the try is
    // about to delete, or nothing once the try applied and before the write back reaches the store. So a start from the
    // model default writes what it read, or the checkpoint written back where it read nothing, at that version before
    // it starts, see resolveStartAt. A dynamic StartAt can read storage itself, so it is asked only once the write back
    // has ended, see resolveStartAt. Otherwise the subscription writes a position, and
    // starts from a checkpoint, only once the try and the write back have ended, since nothing stops the try from
    // removing what it stores.
    //
    // Either way storage is read at the call, see readStoredPosition(String, TakeOver), and the subscription writes
    // only once the position writes the delete waits for have ended. The deletes taken over count this call against
    // them until the subscription that made it is given up, see giveBackPositionDelete.
    private TakeOver takeOverPositionDelete(String subscriptionId) {
        List<Mono<Void>> beforeStorage = new ArrayList<>();
        List<PositionDelete> counted = new ArrayList<>();
        List<PositionDelete> takenOver = new ArrayList<>();
        List<Mono<Void>> writes = new ArrayList<>();
        List<Mono<Void>> restoring = new ArrayList<>();
        long writeVersion = -1;
        @Nullable Checkpoint writtenBack = null;
        boolean restoredFound = false;
        @Nullable Checkpoint restored = null;
        final @Nullable Checkpoint writing;
        @Nullable DeleteDecision decision = null;
        synchronized (positionLock) {
            @Nullable SequencedMap<Mono<Void>, WriteInFlight> inFlight = positionWritesInFlight.get(subscriptionId);
            // The newest one that writes a checkpoint
            writing = inFlight == null ? null
                    : inFlight.sequencedValues().reversed().stream().flatMap(write -> write.writing().stream()).findFirst().orElse(null);
            for (@Nullable PositionDelete delete = positionDeletes.get(subscriptionId); delete != null; delete = delete.earlier) {
                // Retired, and still reached from a later delete of the id that runs after it
                if (delete.retired) {
                    continue;
                }
                delete.takers++;
                counted.add(delete);
                beforeStorage.add(delete.writesInFlight);
                if (!delete.isTakenOver) {
                    delete.isTakenOver = true;
                    takenOver.add(delete);
                }
                Sinks.@Nullable Empty<Void> underWay = delete.tryUnderWay;
                @Nullable Checkpoint stored = delete.storedWhenTried;
                if (delete.takeOver == null && stored == null && underWay != null) {
                    // A try that read nothing removes nothing, so only its end is waited for
                    delete.takeOver = underWay.asMono();
                } else if (delete.takeOver == null && stored != null) {
                    // A try read the checkpoint, and it is written back whether a try is under way, succeeded or
                    // failed, since any of them can have removed it
                    final Mono<Void> writeBack;
                    PositionDelete triedBy = delete;
                    // Two versions above the highest a try read, the second for the position writes
                    if (delete.conditional && delete.versionWhenTried < Long.MAX_VALUE - 1) {
                        writeBack = writeBack(subscriptionId, stored, CheckpointWriteCondition.notOlderThan(delete.versionWhenTried + 1), triedBy);
                        delete.positionWritesVersion = delete.versionWhenTried + 2;
                    } else {
                        CheckpointWriteCondition condition = storage.evaluatesWriteConditionsFor(subscriptionId)
                                ? CheckpointWriteCondition.ifAbsent()
                                : CheckpointWriteCondition.any();
                        // With no try under way it goes at once, since the takeover stops every try from here on. A
                        // try under way can still remove what is written, so it goes once that try has ended. Then not
                        // once every call that took the delete over has given it back, see giveBackPositionDelete,
                        // since what the try removed is then what the cancel asked for.
                        writeBack = underWay == null
                                ? writeBack(subscriptionId, stored, condition, triedBy)
                                : underWay.asMono()
                                .then(Mono.defer(() -> isTakenOverStill(triedBy) ? writeBack(subscriptionId, stored, condition, triedBy) : Mono.<Void>empty()))
                                .cache();
                    }
                    delete.takeOver = writeBack;
                    writes.add(writeBack);
                }
                @Nullable Mono<Void> takeOver = delete.takeOver;
                // A try that read nothing removes nothing, so nothing is written back for it
                if (takeOver != null && delete.storedWhenTried != null) {
                    restoring.add(takeOver);
                }
                if (takeOver != null) {
                    // The newest delete that a try was under way for, whose try read after every earlier one ended
                    if (!restoredFound) {
                        restoredFound = true;
                        restored = delete.storedWhenTried;
                    }
                    if (delete.positionWritesVersion < 0) {
                        beforeStorage.add(takeOver);
                    } else if (delete.positionWritesVersion > writeVersion) {
                        // The newest delete written back at once, whose try read after every earlier one ended
                        writeVersion = delete.positionWritesVersion;
                        writtenBack = delete.storedWhenTried;
                    }
                }
            }
            if (!counted.isEmpty()) {
                decision = deleteDecisions.computeIfAbsent(subscriptionId, DeleteDecision::new);
                decision.undecided++;
                // Counted from the latest delete of the id back, so the first is the newest
                decision.newest = counted.getFirst();
                for (PositionDelete delete : counted) {
                    decision.waiting.add(delete);
                    delete.decision = decision;
                }
            }
        }
        // Outside the lock, since each starts what waits on it
        takenOver.forEach(delete -> delete.takenOverSignal.tryEmitEmpty());
        writes.forEach(write -> write.subscribe(unused -> {
        }, throwable -> {
        }));
        if (counted.isEmpty()) {
            return TakeOver.NONE;
        }
        // A position write of the cancelled subscription still in flight started before any try of the delete it
        // waits for, so it writes a newer checkpoint than one a try read
        @Nullable Checkpoint storedOnceWrittenBack = writing != null ? writing : writtenBack != null ? writtenBack : restored;
        return new TakeOver(Mono.when(beforeStorage).cache(), writeVersion < 0 ? null : CheckpointWriteCondition.notOlderThan(writeVersion),
                writtenBack, storedOnceWrittenBack, Mono.when(restoring), counted, decision);
    }

    // A subscribe, a resume or a start that throws once its generation took over a delete of the id has no
    // subscription that needs the checkpoint the delete was to remove, so the delete goes ahead, as it would had that
    // call never come. What goes ahead is decided once for the id by the last takeover counted in its DeleteDecision
    // to give back or keep, see decideDelete, so the order in which the takeovers end doesn't matter. refused is the
    // writer of the call that threw, which is retired here when that call took a delete over, so nothing it still has
    // under way writes a position, or null.
    private void giveBackPositionDelete(String subscriptionId, TakeOver takeOver, @Nullable PositionWriter refused) {
        if (takeOver.counted.isEmpty()) {
            return;
        }
        beforeATakeOverIsGivenBack.run();
        // Asked before the lock is taken, which is never held while calling the storage. A storage that throws here
        // still has the takeover counted as given back, and a new delete that the decision needs fails with what it
        // threw, so no cancel of the id waits for good or completes with the checkpoint stored.
        boolean conditional;
        @Nullable Exception conditionUnknown = null;
        try {
            conditional = storage.evaluatesDeleteConditions() && storage.evaluatesWriteConditionsFor(subscriptionId);
        } catch (Exception e) {
            conditional = false;
            conditionUnknown = e;
        }
        @Nullable Mono<Void> goneAhead = null;
        @Nullable DeleteDecision decided = null;
        synchronized (positionLock) {
            if (refused != null) {
                refused.retired = true;
            }
            if (takeOver.givenBack) {
                return;
            }
            @Nullable PositionDelete latest = positionDeletes.get(subscriptionId);
            // A takeover kept for good stands for a checkpoint a subscription of the id wrote or starts from, so a give
            // back of it changes nothing unless a delete of the id made after it is the latest, as a cancel of the id
            // makes one before it gives back, or the model is shut down. Its decision was made when it was kept, so it
            // lets no delete go ahead here either way.
            if (takeOver.kept && !shutdown && (latest == null || takeOver.counted.contains(latest))) {
                return;
            }
            takeOver.givenBack = true;
            takeOver.counted.forEach(counted -> counted.takers--);
            if (!takeOver.kept) {
                decided = countDecided(takeOver);
            }
            if (decided != null) {
                goneAhead = decideDelete(subscriptionId, decided, latest, conditional, conditionUnknown);
            }
        }
        if (decided != null) {
            decided.decided.tryEmitEmpty();
        }
        if (goneAhead != null) {
            startDelete(subscriptionId, goneAhead);
        }
    }

    // Called under positionLock by the give-back or the keep that made the decision, once no takeover counted in it is
    // undecided. Nothing goes ahead once the model is shut down. A delete of the id made after every takeover counted,
    // which none took over, goes ahead in place of the deletes in waiting, since it runs anyway. Failing that, nothing
    // goes ahead while a subscription of the id is registered or starting and not retired or overtaken by a cancel, or
    // kept a takeover of the newest delete counted, since it needs the checkpoint, and otherwise a new delete does, which
    // runs after the tries and the write back of the deletes in waiting, and after the position writes in flight, and
    // which is returned to be started once the lock is released. Each delete in waiting whose cancel still waits then
    // waits for what goes ahead too, along with what an earlier decision named, see onceDecided.
    private @Nullable Mono<Void> decideDelete(String subscriptionId, DeleteDecision decision, @Nullable PositionDelete latest, boolean conditional,
                                              @Nullable Exception conditionUnknown) {
        if (shutdown) {
            return null;
        }
        PositionDelete newest = requireNonNull(decision.newest, "a decision counts at least one delete");
        @Nullable Mono<Void> goneAhead = null;
        final Mono<Void> inPlaceOfWaiting;
        if (latest != null && !latest.isTakenOver) {
            // Runs whatever is decided here
            inPlaceOfWaiting = latest.finished.asMono();
        } else if (newest.takers > 0
                   || positionWriters.containsKey(subscriptionId)
                   || positionWritersStarting.getOrDefault(subscriptionId, Set.of()).stream().anyMatch(ReactorDurableSubscriptionModel::startsStill)) {
            return null;
        } else if (conditionUnknown != null) {
            // Neither a conditional nor an unconditional delete is safe to run without knowing which the storage takes
            inPlaceOfWaiting = Mono.error(new IllegalStateException("Could not delete the stored checkpoint of cancelled subscription " + subscriptionId +
                                                                    ", since asking the checkpoint storage whether it evaluates a condition on a delete failed. Cancel it again. "
                                                                    + SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT,
                    conditionUnknown));
        } else {
            Mono<Void> writesInFlight = Mono.when(new ArrayList<>(positionWritesInFlight.getOrDefault(subscriptionId, new LinkedHashMap<>()).sequencedKeySet()));
            // Not the end of the latest delete, which waits for the new delete
            Mono<Void> writtenBack = Mono.when(decision.waiting.stream().map(waiting -> waiting.writtenBack.asMono()).toList());
            PositionDelete delete = new PositionDelete(writesInFlight, conditional, latest, writtenBack);
            // Only assembled here, it calls nothing until it is started
            goneAhead = runPositionDelete(subscriptionId, delete, false);
            positionDeletes.put(subscriptionId, delete);
            inPlaceOfWaiting = goneAhead;
        }
        for (PositionDelete waiting : decision.waiting) {
            if (!waiting.isEnding) {
                @Nullable Mono<Void> namedEarlier = waiting.goneAhead;
                waiting.goneAhead = namedEarlier == null ? inPlaceOfWaiting : Mono.when(namedEarlier, inPlaceOfWaiting);
            }
        }
        return goneAhead;
    }

    private boolean isTakenOverStill(PositionDelete delete) {
        synchronized (positionLock) {
            return delete.takers > 0;
        }
    }

    // Cached, so it writes once whoever waits for it. A refusal means a newer checkpoint is stored already, written at
    // a higher version or after the try ended, which the try does not delete, or one another node moved earlier after
    // the try read, which the try does not delete either. It is made under the generation the try read the checkpoint
    // at, see PositionDelete.generationWhenTried, and the subscription that took over starts from what is stored then.
    // Any other failure is logged at WARN and
    // the write is tried again after a delay that about doubles, as a failed try of the delete is, so it never fails
    // what waits for it. A subscription of the id that waits for it starts once it has succeeded, see
    // takeOverPositionDelete. It ends without writing once every call that took triedBy over has given it back, which a
    // cancel of the id does, since the checkpoint is then what the cancel asked to remove, and once the model is shut
    // down. A pause or a stop gives nothing back, since a resume or a start begins from what this writes.
    private Mono<Void> writeBack(String subscriptionId, Checkpoint stored, CheckpointWriteCondition condition, PositionDelete triedBy) {
        return Mono.defer(() -> storage.save(subscriptionId, stored, condition))
                .contextWrite(triedBy.generationWhenTried::putIn)
                .then()
                .onErrorResume(e -> e instanceof CheckpointWriteConditionNotFulfilledException || e instanceof NewerCheckpointRefusal, __ -> Mono.empty())
                .retryWhen(Retry.from(retries -> retries.concatMap(retry -> {
                    // Read here, since Reactor reuses the signal once this returns
                    Throwable failure = retry.failure();
                    long failedAttempts = retry.totalRetries() + 1;
                    if (shutdown || !isTakenOverStill(triedBy)) {
                        return Mono.<Long>error(failure);
                    }
                    log.warn("Could not write back the stored checkpoint of subscription {} that the delete a cancel of it started had read, on attempt {}. Trying again. The subscription of the id that started meanwhile starts from that checkpoint once this write succeeds.",
                            subscriptionId, failedAttempts, failure);
                    return Mono.firstWithSignal(Mono.delay(retryAfter(failedAttempts)), shutDown.asMono().then(Mono.<Long>error(failure)));
                })))
                // Given up only once nothing waits for it any more
                .onErrorResume(__ -> Mono.empty())
                .cache();
    }

    private static Throwable stoppedBeforeItsTurn(PositionDelete delete) {
        @Nullable Throwable failure = delete.lastFailure.get();
        if (failure == null && delete.earlierFailure != null) {
            failure = delete.earlierFailure.get();
        }
        return failure != null ? failure : new SubscriptionModelShutdownException();
    }

    // About doubles with each failed attempt, between half and one and a half of that, from FIRST_DELETE_RETRY_AFTER
    // and never past LONGEST_DELETE_RETRY_AFTER, so deletes failing together are not tried again together
    private static Duration retryAfter(long failedAttempts) {
        long doubled = FIRST_DELETE_RETRY_AFTER.toMillis() << Math.min(failedAttempts - 1, 16);
        long withJitter = (long) (Math.min(doubled, LONGEST_DELETE_RETRY_AFTER.toMillis()) * ThreadLocalRandom.current().nextDouble(0.5, 1.5));
        return Duration.ofMillis(Math.max(FIRST_DELETE_RETRY_AFTER.toMillis(), Math.min(withJitter, LONGEST_DELETE_RETRY_AFTER.toMillis())));
    }

    private void startDelete(String subscriptionId, Mono<Void> delete) {
        delete.subscribe(unused -> {
        }, throwable -> log.warn("Failed to delete the stored checkpoint of cancelled subscription {} before the model was shut down. Cancel it again once it runs, or a later subscribe with the subscription-model default start position resumes from that checkpoint. "
                                                    + SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT, subscriptionId, throwable));
    }

    /**
     * Shut this model down. A subscription this model drives that has not started by then ends
     * {@link Subscription#waitUntilStarted()} with {@link SubscriptionModelShutdownException}. One that already started
     * keeps that outcome. Once this is called no checkpoint write begins, for those subscriptions or for one already
     * handed to such a wrapped model. A step toward starting a subscription that passed its last check before this was
     * called can still begin after this returns, which is resolving its dynamic start position, reading the checkpoint,
     * subscribing to the feed or handing it to that wrapped model. It runs to its end, and this model discards its
     * result. This method waits for none of these steps, and a subscription the wrapped model makes in one of them is
     * cancelled there once that model has taken it. A failure of that cancel is logged as an error, since this method
     * has nothing to fail. Once this returns, this model does not run the action of a subscription it handed to such a
     * wrapped model, for an event that model delivers after that.
     * <p>
     * A call of an action that is already running when this is called is not waited for, so it can still be running
     * after this returns. No checkpoint is written for the event it handles, so the checkpoint stored before that event
     * stays, and the next subscribe of the id that resumes from it, with a new model or after a restart, delivers that
     * event again. Waiting for the call would let one action that never ends hold up the shutdown of every
     * subscription.
     */
    @Override
    public void shutdown() {
        if (delegate != null) {
            // Before the writers are retired, so a subscribe that checks from here on is not handed over, and one
            // that the wrapped model is taking right now cancels the subscription there itself once it has been taken.
            // Neither is waited for.
            shutdown = true;
            shutDown.tryEmitEmpty();
            synchronized (positionLock) {
                // An action the wrapped model is still running then saves no position, and neither does a subscribe
                // still reading where to start
                positionWriters.values().forEach(ReactorDurableSubscriptionModel::retireAtShutdown);
                positionWriters.clear();
                positionWritersStarting.values().forEach(writers -> writers.forEach(ReactorDurableSubscriptionModel::retireAtShutdown));
                delegatedSubscriptionIds.clear();
            }
            QuietPositionReportingSubscriptions.findIn(delegate).ifPresent(model -> model.removeQuietPositionListener(quietPositionListener));
            historyLossReporting().ifPresent(model -> model.removeHistoryLossListener(restartPositionListener));
            delegate.shutdown();
            return;
        }
        final List<InternalSubscription> ended;
        synchronized (this) {
            shutdown = true;
            running = false;
            ended = new ArrayList<>(runningSubscriptions.values());
            ended.addAll(pausedSubscriptions.values());
            synchronized (positionLock) {
                for (InternalSubscription internalSubscription : ended) {
                    internalSubscription.writer.retired = true;
                }
                positionWriters.clear();
            }
            runningSubscriptions.clear();
            pausedSubscriptions.clear();
        }
        // After the flag, so a subscription that starts from here on is disposed by the swap and its waitUntilStarted()
        // ends with SubscriptionModelShutdownException
        shutDown.tryEmitEmpty();
        ended.forEach(internalSubscription -> {
            internalSubscription.disposable.dispose();
            endPresentRead(internalSubscription);
        });
    }

    // Once the subscription has ended, and not when only a pause or a stop disposed its generation
    private static void endPresentRead(InternalSubscription generation) {
        @Nullable PresentRead present = generation.present;
        if (present != null) {
            present.end();
        }
    }

    // Called under positionLock
    private static void retireAtShutdown(PositionWriter writer) {
        if (!writer.retired) {
            writer.retired = true;
            writer.retiredByShutdown = true;
        }
    }

    /**
     * Stop this model. When this model drives its subscriptions itself, each running subscription is paused as
     * {@link #pauseSubscription(String)} pauses it. When it hands them to a wrapped model, that model stops, and a
     * subscription that is starting again there stays paused until a start resumes it.
     */
    @Override
    public void stop() {
        if (delegate != null) {
            List<KeptLifecycle> passing = keepOrCountForEveryId(true, false);
            try {
                delegate.stop();
            } finally {
                passing.forEach(this::passed);
            }
            return;
        }
        final Map<String, InternalSubscription> paused = new HashMap<>();
        synchronized (this) {
            if (shutdown) {
                return;
            }
            running = false;
            // Snapshot the ids first, since ConcurrentHashMap#forEach is only weakly consistent, so iterating it while
            // removing could skip subscriptions
            for (String subscriptionId : new ArrayList<>(runningSubscriptions.keySet())) {
                InternalSubscription internalSubscription = runningSubscriptions.remove(subscriptionId);
                if (internalSubscription != null) {
                    pausedSubscriptions.put(subscriptionId, internalSubscription);
                    retire(subscriptionId, internalSubscription);
                    paused.put(subscriptionId, internalSubscription);
                }
            }
        }
        paused.forEach(ReactorDurableSubscriptionModel::pausedBeforeStarting);
    }

    /**
     * Start this model, and with {@code resumeSubscriptionsAutomatically} start every subscription registered while it
     * was stopped.
     * <p>
     * A subscription whose position could not be read when it was registered is refused, and the rest are started all
     * the same, so one broken subscription does not withhold the others. Each refusal ends
     * {@link Subscription#waitUntilStarted()} of the subscription that {@code subscribe(..)} returned, so this call
     * does not report it. The function of a {@link StartAt#dynamic(java.util.function.Supplier) dynamic} start position
     * runs on a thread of this model's own, and this call returns before the function answers, so a function that
     * blocks holds up neither this call nor the other subscriptions. The function doesn't see the caller's
     * thread-locals, such as the MDC. What it throws fails {@link Subscription#waitUntilStarted()} of the subscription
     * that {@code subscribe(..)} returned, is logged at {@code ERROR} and keeps the subscription paused. A
     * dynamic start position whose subscription waits for a checkpoint to be written back, see
     * {@link #cancelSubscription(String)}, is asked once that write back has ended.
     * <p>
     * This call waits for no read of where the feed is. A subscription from the subscription-model default starts from
     * the position asked for when it was registered, and one from {@link StartAt#now()} from where the feed was at its
     * subscribe, see the class documentation, so a read that never answers holds up neither this call nor the other
     * subscriptions. When a dynamic start position answers the subscription-model default, the
     * subscription starts from where the feed was at its subscribe, and when it answers {@link StartAt#now()}, from
     * where the feed was when the subscription was first started, which is this call for one registered while this
     * model was stopped.
     *
     * @see SubscriptionModelLifeCycle#start(boolean)
     */
    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        if (delegate != null) {
            // A start that resumes nothing keeps a subscription paused that the wrapped model registered while stopped,
            // so one that waits to be handed over meanwhile stays paused too
            boolean wrappedStopped = !resumeSubscriptionsAutomatically && !delegate.isRunning();
            List<KeptLifecycle> passing = keepOrCountForEveryId(resumeSubscriptionsAutomatically ? false : null, wrappedStopped);
            try {
                delegate.start(resumeSubscriptionsAutomatically);
            } finally {
                passing.forEach(this::passed);
            }
            return;
        }
        final List<Reservation> reservations = new ArrayList<>();
        synchronized (this) {
            if (shutdown) {
                return;
            }
            running = true;
            if (resumeSubscriptionsAutomatically) {
                // Snapshot the ids first, for the same reason as stop()
                for (String subscriptionId : new ArrayList<>(pausedSubscriptions.keySet())) {
                    InternalSubscription paused = pausedSubscriptions.remove(subscriptionId);
                    if (paused != null) {
                        reservations.add(reserveToResume(subscriptionId, paused));
                    }
                }
            }
        }
        Throwable first = null;
        for (Reservation reservation : reservations) {
            try {
                startReserved(reservation, null);
            } catch (Throwable e) {
                releaseReservation(reservation);
                if (first == null) {
                    first = e;
                } else if (first != e) {
                    first.addSuppressed(e);
                }
            }
        }
        if (first != null) {
            throw thrownAsItIs(first);
        }
    }

    // Throws throwable as it is, a checked exception thrown from Kotlin too, without declaring it. Declared to return,
    // so a caller can write throw thrownAsItIs(throwable).
    @SuppressWarnings("unchecked")
    private static <T extends Throwable> RuntimeException thrownAsItIs(Throwable throwable) throws T {
        throw (T) throwable;
    }

    @Override
    public boolean isRunning() {
        if (delegate != null) {
            return delegate.isRunning();
        }
        return running;
    }

    @Override
    public boolean isRunning(String subscriptionId) {
        if (delegate != null) {
            @Nullable Boolean paused = keptPaused(delegate, subscriptionId);
            return paused != null ? !paused : delegate.isRunning(subscriptionId);
        }
        return !shutdown && runningSubscriptions.containsKey(subscriptionId);
    }

    @Override
    public boolean isPaused(String subscriptionId) {
        if (delegate != null) {
            @Nullable Boolean paused = keptPaused(delegate, subscriptionId);
            return paused != null ? paused : delegate.isPaused(subscriptionId);
        }
        return !shutdown && pausedSubscriptions.containsKey(subscriptionId);
    }

    // Whether the state kept for the id is paused, see keeping, or null when no state is kept for it, or the model is
    // shut down, and the wrapped model answers. With nothing asked for yet, the state is the one the wrapped model has
    // or would register the subscription in, see pausedOnceHeld.
    private @Nullable Boolean keptPaused(SubscriptionModel delegate, String subscriptionId) {
        final boolean kept;
        final @Nullable Boolean paused;
        synchronized (positionLock) {
            @Nullable KeptLifecycle keeping = shutdown ? null : keeping(subscriptionId);
            kept = keeping != null;
            paused = keeping == null ? null : keeping.paused;
        }
        if (!kept) {
            return null;
        }
        return paused != null ? paused : pausedOnceHeld(delegate, subscriptionId);
    }

    // Called under positionLock
    private boolean isStartedAgain(String subscriptionId) {
        @Nullable PositionWriter registered = positionWriters.get(subscriptionId);
        return registered != null && keepingFor(registered) != null;
    }

    // Called under positionLock. The wrapped model refuses a duplicate only while it holds the subscription, which it
    // does not for a moment while startAgainInWrappedModel starts it there again, nor once a cancel of the id has
    // reached it. A cancel, a pause or a resume this model sends it goes by id, so it would reach a later subscription
    // of the id, and a subscribe is refused until each of them has ended.
    private boolean refusesSubscribeOf(String subscriptionId) {
        return refusesSubscribeOf(subscriptionId, false);
    }

    // Called under positionLock. With waitsOutWrappedCalls, a call in flight is left for the caller to wait out, see
    // onceNoWrappedCallInFlight.
    private boolean refusesSubscribeOf(String subscriptionId, boolean waitsOutWrappedCalls) {
        return isStartedAgain(subscriptionId) || !waitsOutWrappedCalls && wrappedCallsInFlight.containsKey(subscriptionId);
    }

    // Called under positionLock. The state kept for the subscription registered under the id while
    // startAgainInWrappedModel starts it again, or for one that waits to be handed over, see
    // startDelegatedOnceRestored, or null when none is kept.
    private @Nullable KeptLifecycle keeping(String subscriptionId) {
        @Nullable PositionWriter registered = positionWriters.get(subscriptionId);
        if (registered != null) {
            return keepingFor(registered);
        }
        // At most one writer of the id that still starts keeps a state, see keepsForAnotherWriter, and one a cancel
        // overtook keeps nothing that a later call is to reach
        for (PositionWriter starting : positionWritersStarting.getOrDefault(subscriptionId, Set.of())) {
            @Nullable KeptLifecycle kept = startsStill(starting) ? keepingFor(starting) : null;
            if (kept != null) {
                return kept;
            }
        }
        return null;
    }

    // Called under positionLock. The ids of the subscriptions that wait to be handed over, which keep their state here
    // until then. A writer that a cancel overtook, or that was retired, waits for nothing.
    private Stream<String> waitingToBeHandedOver() {
        return positionWritersStarting.entrySet().stream()
                .filter(starting -> starting.getValue().stream().anyMatch(writer -> startsStill(writer) && keepingFor(writer) != null))
                .map(Map.Entry::getKey)
                .toList()
                .stream();
    }

    // Called under positionLock
    private static @Nullable KeptLifecycle keepingFor(PositionWriter writer) {
        @Nullable KeptLifecycle kept = writer.kept;
        return kept != null && kept.keeping ? kept : null;
    }

    // For a stop or a start of the wrapped model. For each id that startAgainInWrappedModel starts again or that waits
    // to be handed over, keeps the state that a stop, or a start that resumes every subscription, asks for, and counts
    // the call for each subscription that can still start again, see countPassing, which the caller answers through
    // passed once the wrapped model has returned. A start that resumes nothing asks for no state, so pause is null.
    // With pausedWhereNothingIsKept, a state not asked for yet is kept as paused.
    private List<KeptLifecycle> keepOrCountForEveryId(@Nullable Boolean pause, boolean pausedWhereNothingIsKept) {
        final List<KeptLifecycle> passing = new ArrayList<>();
        final List<Sinks.Empty<Void>> unpaused = new ArrayList<>();
        synchronized (positionLock) {
            Set<PositionWriter> writers = new HashSet<>(positionWriters.values());
            positionWritersStarting.values().forEach(writers::addAll);
            for (PositionWriter writer : writers) {
                @Nullable KeptLifecycle kept = writer.kept;
                if (kept == null) {
                    continue;
                }
                if (!kept.keeping) {
                    kept.passing++;
                    passing.add(kept);
                } else if (pause != null) {
                    Sinks.@Nullable Empty<Void> resumed = kept.ask(pause);
                    if (resumed != null) {
                        unpaused.add(resumed);
                    }
                } else if (pausedWhereNothingIsKept && kept.paused == null) {
                    kept.ask(true);
                }
            }
        }
        unpaused.forEach(Sinks.Empty::tryEmitEmpty);
        return passing;
    }

    // Ends the count of a call that passed to the wrapped model, see passOrKeep, and lets a start again that waits for
    // the calls counted go on once the last has returned
    private void passed(KeptLifecycle kept) {
        Sinks.@Nullable Empty<Void> allPassed = null;
        synchronized (positionLock) {
            kept.passing--;
            if (kept.passing == 0) {
                allPassed = kept.passed;
                kept.passed = null;
            }
        }
        if (allPassed != null) {
            allPassed.tryEmitEmpty();
        }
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
     * Synchronized when this model drives its subscriptions itself, because a subscription moves between the two maps
     * in two steps, so an unsynchronized reader can read between them and miss an id that exists. It also keeps a
     * caller from seeing the ids of a model that {@link #shutdown()} has already flagged as shut down but not yet
     * cleared.
     */
    @Override
    public Set<String> subscriptionIds() {
        if (delegate != null) {
            // The wrapped model owns the subscriptions now, so ask it when it can be asked. The ids handed to it
            // through this model are the fallback for one that cannot.
            if (delegate instanceof IntrospectableSubscriptions introspectable) {
                Set<String> ids = introspectable.subscriptionIds();
                // The wrapped model does not have an id that startAgainInWrappedModel has cancelled there and not
                // subscribed again yet, nor one that waits to be handed over
                final Set<String> notThereYet;
                synchronized (positionLock) {
                    notThereYet = Stream.concat(positionWriters.keySet().stream().filter(this::isStartedAgain), waitingToBeHandedOver())
                            .filter(id -> !ids.contains(id))
                            .collect(Collectors.toUnmodifiableSet());
                }
                return notThereYet.isEmpty() ? ids : Stream.concat(ids.stream(), notThereYet.stream()).collect(Collectors.toUnmodifiableSet());
            }
            synchronized (positionLock) {
                return Stream.concat(delegatedSubscriptionIds.stream(), waitingToBeHandedOver()).collect(Collectors.toUnmodifiableSet());
            }
        }
        synchronized (this) {
            return Stream.concat(runningSubscriptions.keySet().stream(), pausedSubscriptions.keySet().stream())
                    .collect(Collectors.toUnmodifiableSet());
        }
    }

    // What one generation of a subscription writes its positions through, and what tells whether that generation is
    // still the live one for its id. retired, overtakenByCancel, retiredByShutdown and handingOver are read and changed
    // under positionLock only.
    private static final class PositionWriter {
        // Its takeover of the deletes of the id that a cancel started, see takeOverPositionDelete. Set before the
        // generation reads or writes anything.
        private volatile TakeOver takeOver = TakeOver.NONE;
        // The checkpoint generation the storage answered the start position of this generation with, and its saves are
        // made under, see CheckpointGeneration. Recorded by the storage reads of resolveStartAt and startAtTheCall, and by
        // every write of writePosition.
        private final CheckpointGeneration checkpointGeneration = new CheckpointGeneration();
        // The read of the generation stored at the call, for a start position other than the subscription-model
        // default, which every write of writePosition waits for, and null otherwise, see readGenerationAtTheCall
        private volatile @Nullable Mono<Void> generationAtTheCall;
        // Where the feed was at the call, for a subscribe handed to the wrapped model, and null otherwise. Logged at
        // WARN once the writer no longer starts when globalCheckpointAsOfNow() threw and nothing read it, see
        // positionWriterNoLongerStarting.
        private volatile @Nullable Moment present;
        // The takeovers of the generations before it in its run, see InternalSubscription.takenOverBefore, which it
        // keeps with its own, see keepTakeOvers
        private List<TakeOver> takenOverBefore = List.of();
        // Stands for the subscribe this generation belongs to, and is shared by every generation that a pause, a resume,
        // a retry or a start of the model begins for it, so each asks a dynamic start position only once the call of the
        // one before has returned, see startPositionCalls. A subscribe of the id after a cancel gets a new one.
        private volatile Object subscribe = new Object();
        // Set under positionLock once this model retires the writer, and never cleared. Each reader treats the writer
        // as ended at its own check. The flag itself stops no step already past a check, or one with no check of its
        // own.
        private boolean retired;
        // Set by a cancel of the id while the subscribe was still reading where to start or handing the subscription
        // over, after which none of its writes start, its action does not run and the subscribe ends. Set with retired
        // as well on the writer a cancel removes from positionWriters.
        private boolean overtakenByCancel;
        // Set with retired, for a writer not retired already, by a shutdown of a model that hands its subscriptions to
        // a wrapped model, so a start again in the wrapped model that the shutdown ends fails with
        // SubscriptionModelShutdownException
        private boolean retiredByShutdown;
        // Set once a position write of the writer succeeded, after which a delete it took over no longer removes that
        // position when the subscription ends before it started, see giveBackUnlessWritten. Read and changed under
        // positionLock only.
        private boolean wrotePosition;
        // Set while the wrapped model takes the subscribe, and completed once that hand-over has ended, including the
        // cancel in the wrapped model that a cancel or a shutdown which came meanwhile makes it send
        private Sinks.@Nullable Empty<Void> handingOver;
        // Fails with OvertakenByCancel once overtakenByCancel is set, which ends the read of the start position that
        // the subscribe waits for before its hand-over, and the read of the checkpoint to start again from after a
        // refusal, see startAgainAfterRefusal
        private final Sinks.Empty<Void> overtaken = Sinks.empty();
        // Set by a subscribe handed to the wrapped model from the subscription-model default, and ends once the start
        // position it was handed from is recorded, with the position to start it again from, if any, see
        // startAtTheCall. Null otherwise.
        private volatile @Nullable Mono<Optional<Checkpoint>> settled;
        // Set when the function of a dynamic StartAt threw once a write back it waited for had ended, see resolveStartAt
        // and askOnItsOwnThread
        private volatile boolean startPositionThrew;
        // Set when settled is, in the step that marks the hand-over, or before that for a subscription that waits to be
        // handed over, see startDelegatedOnceRestored. Taken away once settled has ended without a start again, or once
        // the state kept is in place in the wrapped model. Read and changed under positionLock only.
        private @Nullable KeptLifecycle kept;
        // Set by each action this model hands the wrapped model for the writer, see persistingAction
        private volatile @Nullable QuietSaves quietSaves;
        // Set when the subscription starts from the position storage held for it or the one recorded for it, see
        // readStartPosition, and never for a StartAt of the caller's own
        private volatile boolean startsFromAStoredPosition;
        // What the subscription was handed to the wrapped model with, which a start again after a save refused for its
        // generation subscribes with too, see startAgainAfterRefusal. Null for a generation this model drives itself.
        private volatile @Nullable HandedOver handedOverWith;
    }

    // The filter and the caller's action of a subscription handed to the wrapped model
    private record HandedOver(@Nullable SubscriptionFilter filter, Function<CloudEvent, Mono<Void>> action) {
    }

    // Whether the quiet position of a subscription in the wrapped model may be saved, for one action handed to it
    private static final class QuietSaves {
        // Set for the first action of a writer with settled, see startAtTheCall, and null otherwise
        private final @Nullable Mono<Optional<Checkpoint>> settled;
        // When a position was last saved, as System.nanoTime(). Starts when the action is made, so the first quiet
        // position is saved one interval later.
        private volatile long lastWrite = System.nanoTime();
        // Both read and changed while holding this object's monitor
        private int deliveriesUnderWay;
        // Before the first event, whether a position of the subscription is stored, so a quiet save moves that position
        // on and never stores the first one for a subscription that stores no position of its own
        private boolean latestStored;

        private QuietSaves(@Nullable Mono<Optional<Checkpoint>> settled, boolean positionStored) {
            this.settled = settled;
            this.latestStored = positionStored;
        }

        private synchronized void deliveryStarted() {
            deliveriesUnderWay++;
            latestStored = false;
        }

        private synchronized void deliveryEnded(boolean stored) {
            deliveriesUnderWay--;
            latestStored = stored;
        }

        private synchronized boolean allowed() {
            return deliveriesUnderWay == 0 && latestStored;
        }

        private void wrote() {
            lastWrite = System.nanoTime();
        }
    }

    // The calls of one id counted by wrappedCallDecided, and what is emitted once none is in flight. Read and changed
    // under positionLock only.
    private static final class WrappedCallsInFlight {
        private int count;
        private final Sinks.Empty<Void> noneInFlight = Sinks.empty();
    }

    // The state a pause, a resume, a stop or a start asks for a subscription handed to the wrapped model while
    // startAgainInWrappedModel starts it there again, or for one that waits to be handed over, see passOrKeep. The
    // fields that are not final are read and changed under positionLock only.
    private static final class KeptLifecycle {
        // Set from the start again on, or from before the hand-over for a subscription that waits to be handed over,
        // after which a call no longer passes to the wrapped model and its state is kept here, until the wrapped model
        // has that state
        private boolean keeping;
        // The calls that passed to the wrapped model and have not returned yet, and what the start again waits on for
        // them, if it does
        private int passing;
        private Sinks.@Nullable Empty<Void> passed;
        // Whether the state kept is paused, null until the start again or a call has read the one the wrapped model has
        private @Nullable Boolean paused;
        // How many times a state was asked for, so applyKeptLifecycle tells a call made after the wrapped model refused
        // one from the call it refused
        private long asks;
        // Set once a pause or a resume was kept here instead of passing to the wrapped model. A stop or a start reaches
        // the wrapped model as well as asking for a state here, so a state only they asked for is there already.
        private boolean askedByACall;
        // Emitted once the state kept is no longer paused or the keeping ends, and replaced by a pause
        private Sinks.Empty<Void> unpaused = Sinks.empty();
        // Ends once the wrapped model has the state kept, or fails with what ended the start again
        private final Sinks.Empty<Void> applied = Sinks.empty();

        // Answers what to emit once positionLock is released, if anything
        private Sinks.@Nullable Empty<Void> ask(boolean pause) {
            boolean wasPaused = Boolean.TRUE.equals(paused);
            paused = pause;
            asks++;
            if (pause) {
                if (!wasPaused) {
                    unpaused = Sinks.empty();
                }
                return null;
            }
            return unpaused;
        }
    }

    // What a generation that took over the deletes of its id waits for before it writes a position or starts from a
    // checkpoint, the condition its position writes go on, null for none, the checkpoint written back at once, null for
    // none, and the checkpoint that storage holds once the position writes in flight and the deletes have ended, null
    // for none. See takeOverPositionDelete.
    private static final class TakeOver {
        private static final TakeOver NONE = new TakeOver(Mono.empty(), null, null, null, Mono.empty(), List.of(), null);
        private final Mono<Void> beforeStorage;
        private final @Nullable CheckpointWriteCondition writeCondition;
        private final @Nullable Checkpoint writtenBack;
        private final @Nullable Checkpoint restored;
        // Ends once storage holds again what each try of the deletes taken over read, written back by this takeover or
        // an earlier one of the id, see takeOverPositionDelete. Never fails, see writeBack.
        private final Mono<Void> restoredInStorage;
        // The deletes this takeover counts itself against, see giveBackPositionDelete
        private final List<PositionDelete> counted;
        // The decision of the id this takeover counts in until it is given back or kept, null for NONE
        private final @Nullable DeleteDecision decision;
        // Both read and changed under positionLock only
        private boolean givenBack;
        private boolean kept;
        // Set before anything that waits for restoredInStorage learns that it ended
        private volatile boolean restoringEnded;

        private TakeOver(Mono<Void> beforeStorage, @Nullable CheckpointWriteCondition writeCondition, @Nullable Checkpoint writtenBack,
                         @Nullable Checkpoint restored, Mono<Void> restoredInStorage, List<PositionDelete> counted,
                         @Nullable DeleteDecision decision) {
            this.decision = decision;
            this.beforeStorage = beforeStorage;
            this.writeCondition = writeCondition;
            this.writtenBack = writtenBack;
            this.restored = restored;
            this.restoredInStorage = restoredInStorage
                    .doOnTerminate(() -> restoringEnded = true)
                    .cache();
            this.counted = counted;
            // Subscribed at once, so the wait starts with the takeover rather than with whatever first reads it
            beforeStorage.subscribe(unused -> {
            }, __ -> {
            });
            this.restoredInStorage.subscribe(unused -> {
            }, __ -> {
            });
        }
    }

    // What storage held when a subscribe asked it before reading where the feed is, and the takeover that read came
    // after
    private record StoredAtTheCall(Mono<Checkpoint> read, TakeOver takeOver, CheckpointGeneration generation) {
    }

    // A delete of a stored position that cancelSubscription started. The fields that are not final are read and
    // changed under positionLock only.
    private static final class PositionDelete {
        // The position writes of the id in flight when the cancel came, which the delete runs after
        private final Mono<Void> writesInFlight;
        // Whether each try deletes on the condition that the stored version is not above the one it read, decided at
        // the cancel. Only then can a takeover write the stored checkpoint back instead of waiting for the try.
        private final boolean conditional;
        // Emitted once the delete has ended and been taken out of positionDeletes
        private final Sinks.Empty<Void> ended = Sinks.empty();
        // Emitted once the tries have ended, and the write back of a takeover with them
        private final Sinks.Empty<Void> writtenBack = Sinks.empty();
        // What a delete that goes ahead in place of the ones a failed call took over waits for instead of the end of
        // the delete it runs after, see giveBackPositionDelete. Null for a delete a cancel started.
        private final @Nullable Mono<Void> runsAfter;
        // Emitted once a subscription of the id has taken the delete over
        private final Sinks.Empty<Void> takenOverSignal = Sinks.empty();
        private final AtomicReference<Throwable> lastFailure = new AtomicReference<>();
        // The last error of the earlier delete of the id, which this delete ends with when a shutdown comes before its
        // own first try
        private final @Nullable AtomicReference<Throwable> earlierFailure;
        // The earlier delete of the id that this delete runs after, until this delete has ended
        private @Nullable PositionDelete earlier;
        private boolean isTakenOver;
        // Set while a try calls the storage
        private Sinks.@Nullable Empty<Void> tryUnderWay;
        // The checkpoint the last try that found one read, kept until the delete is retired, and the highest version a
        // try read when the delete is conditional, see deleteUnlessTakenOver
        private @Nullable Checkpoint storedWhenTried;
        private long versionWhenTried;
        // The generation storedWhenTried was read at, which a write back is made under, so it replaces nothing another
        // node moved earlier after the try read, see CheckpointGeneration
        private final CheckpointGeneration generationWhenTried = new CheckpointGeneration();
        // The generation the first try that read one read, which every later try deletes under too, so a try after a
        // peer moved the checkpoint earlier removes nothing, see fenceOfTheFirstTry
        private final CheckpointGeneration generationOfTheFirstTry = new CheckpointGeneration();
        // What a subscription that took the delete over waits for, set by the first one that came once a try had
        // read a checkpoint, or while a try that read nothing was under way
        private @Nullable Mono<Void> takeOver;
        // The version the position writes of a subscription that took the delete over go at, set where the write back
        // goes at once, and -1 otherwise
        private long positionWritesVersion = -1;
        // How many calls that took the delete over have not given it back, kept ones included, see
        // giveBackPositionDelete
        private int takers;
        // The decision of the id that the latest takeover of this delete counts in. The cancel that started the
        // delete waits until it is made, see onceDecided.
        private @Nullable DeleteDecision decision;
        // Emitted once what runPositionDelete returns for this delete has ended, with its error when it failed
        private final Sinks.Empty<Void> finished = Sinks.empty();
        // The end of each delete that goes ahead in place of this delete, a new delete or a later delete of the id made
        // by then, as decideDelete names it. The cancel that started this delete waits for it once the decision it
        // waits for is made, see onceDecided, which takes and clears it.
        private @Nullable Mono<Void> goneAhead;
        // Set once the cancel waits for nothing more, after which goneAhead is no longer set
        private boolean isEnding;
        // Set once the delete is taken out of positionDeletes, after which nothing is written back for it, see
        // retireDelete
        private boolean retired;

        private PositionDelete(Mono<Void> writesInFlight, boolean conditional, @Nullable PositionDelete earlier, @Nullable Mono<Void> runsAfter) {
            this.writesInFlight = writesInFlight;
            this.conditional = conditional;
            this.earlier = earlier;
            this.earlierFailure = earlier == null ? null : earlier.lastFailure;
            this.runsAfter = runsAfter;
        }

        // What the storage delete of a try is made under, the generation the first try that read one read, recorded
        // from tried when no try read one before. A fresh instance, so what the delete records changes neither that
        // generation nor tried. The tries run one after the other.
        private CheckpointGeneration fenceOfTheFirstTry(CheckpointGeneration tried) {
            if (generationOfTheFirstTry.current().isEmpty()) {
                generationOfTheFirstTry.observedAs(tried);
            }
            CheckpointGeneration fence = new CheckpointGeneration();
            fence.observedAs(generationOfTheFirstTry);
            return fence;
        }
    }

    // One per id while a takeover of a delete of the id has been neither given back nor kept, and the one owner of
    // what goes ahead in place of the deletes those takeovers counted. A takeover made while it exists counts in it,
    // so a cancel whose delete a later takeover counts too waits for that one as well. The give-back or keep that brings
    // undecided to zero decides for every delete in waiting at once, whichever order the takeovers end in, and takes
    // the decision out of deleteDecisions, see decideDelete. Read and changed under positionLock only.
    private static final class DeleteDecision {
        private final String subscriptionId;
        // Takeovers counted in this decision that have been neither given back nor kept
        private int undecided;
        // The deletes the takeovers counted, whose cancels wait for this decision
        private final Set<PositionDelete> waiting = new LinkedHashSet<>();
        // The newest delete a takeover counted. A kept takeover holds the checkpoint against the decision only when it
        // counted that delete, since a later cancel of the id ends the subscription that kept it.
        private @Nullable PositionDelete newest;
        // Emitted once the decision is made
        private final Sinks.Empty<Void> decided = Sinks.empty();

        private DeleteDecision(String subscriptionId) {
            this.subscriptionId = subscriptionId;
        }
    }

    // A call counted in outstandingStartPositionCalls. The thread that calls the function gives it back once the
    // function returns or throws, and a start that ends before that thread calls the function gives it back instead.
    private static final class StartPositionCall {
        private final ConcurrentMap<String, Integer> outstanding;
        private final ConcurrentMap<String, Sinks.Empty<Void>> returned;
        private final String subscriptionId;
        private final AtomicBoolean decided = new AtomicBoolean();

        private StartPositionCall(ConcurrentMap<String, Integer> outstanding, ConcurrentMap<String, Sinks.Empty<Void>> returned, String subscriptionId) {
            this.outstanding = outstanding;
            this.returned = returned;
            this.subscriptionId = subscriptionId;
        }

        // Null while START_POSITION_CALLS_PER_ID calls of the id are outstanding, and returned then holds what the
        // next give back of the id completes
        private static @Nullable StartPositionCall take(ConcurrentMap<String, Integer> outstanding, ConcurrentMap<String, Sinks.Empty<Void>> returned, String subscriptionId) {
            AtomicBoolean taken = new AtomicBoolean();
            outstanding.compute(subscriptionId, (id, calls) -> {
                if (calls != null && calls >= START_POSITION_CALLS_PER_ID) {
                    returned.computeIfAbsent(id, __ -> Sinks.empty());
                    return calls;
                }
                taken.set(true);
                return calls == null ? 1 : calls + 1;
            });
            return taken.get() ? new StartPositionCall(outstanding, returned, subscriptionId) : null;
        }

        // False once a start that ended gave the call back, and the function is then not called
        private boolean begin() {
            return decided.compareAndSet(false, true);
        }

        private void giveBackUnlessBegun() {
            if (decided.compareAndSet(false, true)) {
                giveBack();
            }
        }

        // Completed outside compute, since a start woken by it takes a call of the same id at once
        private void giveBack() {
            AtomicReference<Sinks.Empty<Void>> waiting = new AtomicReference<>();
            outstanding.computeIfPresent(subscriptionId, (id, calls) -> {
                waiting.set(returned.remove(id));
                return calls == 1 ? null : calls - 1;
            });
            Sinks.Empty<Void> woken = waiting.get();
            if (woken != null) {
                woken.tryEmitEmpty();
            }
        }
    }

    // What capturePositionUnlessStored answers when storage holds a checkpoint. Reaches a caller only when that
    // checkpoint is gone by the time a later generation of the subscription reads storage, where nothing tells where
    // the feed was when it was subscribed. Starting from where the feed is then could skip events, and a cancel deletes
    // whatever is stored by then, so the only remedy named is a start position of the caller's own.
    private static final class CheckpointStored extends IllegalStateException {
        CheckpointStored(String subscriptionId) {
            super("A checkpoint was stored for subscription " + subscriptionId + " when it was subscribed, so where the feed was " +
                  "then was not read, and storage holds no checkpoint for it now. It is refused rather than started from " +
                  "where the feed is now, which could skip events it has not handled. Subscribe it again with a StartAt " +
                  "of your own, from before the first event it has not handled.");
        }
    }

    // What ends a subscribe that a cancel of its id overtook while it waited for its start position to be read
    private static final class OvertakenByCancel extends CancellationException {
        OvertakenByCancel(String subscriptionId) {
            super("Subscription " + subscriptionId + " was cancelled before it started");
        }
    }

    // What a hand-over that waits out the calls this model sent the wrapped model for the id fails with when it found
    // one in flight, after which it waits for that call and checks again, see onceNoWrappedCallInFlight. Never leaves
    // this model.
    private static final class WrappedCallStillInFlight extends RuntimeException {
        WrappedCallStillInFlight() {
            super(null, null, false, false);
        }
    }

    private enum Registration {
        REGISTERED, OVERTAKEN, SHUT_DOWN
    }

    // What a subscribe, a resume or a start of this model decided under the monitor, for startReserved to start once
    // it is released. running is false for a subscription registered while this model is stopped.
    private record Reservation(String subscriptionId, InternalSubscription subscription, @Nullable InternalSubscription replaced,
                               boolean running) {
    }

    // Where the feed was at one moment, for one subscription that may start from StartAt.now(). Everything that waits
    // for it shares one read, so the wrapped model is asked at most once at a time, and the answer is kept once it
    // arrives. A read that fails is forgotten and completes what waits for it empty, so the next answer() reads again.
    // What globalCheckpointAsOfNow() threw at the call fails every answer() instead. Each read that fails logs one WARN
    // here, numbered by the reads that failed, however many wait for it. A WARN is also logged every
    // STILL_WAITING_FOR_A_POSITION_READ_EVERY while something waits for the read through answer(), and not while only
    // readAhead() started it. Disposing what waits does not cancel the read, so a resume after a pause or a stop waits
    // for the same read. Only end() cancels it, which is called once the subscription itself has ended.
    private static final class PresentRead {
        private final String subscriptionId;
        // Each read and changed under the monitor of this read
        private @Nullable Moment moment;
        private @Nullable Optional<Checkpoint> answered;
        private Sinks.@Nullable One<Optional<Checkpoint>> inFlight;
        private @Nullable Disposable reading;
        private boolean ended;
        private long failedReads;

        private PresentRead(String subscriptionId) {
            this.subscriptionId = subscriptionId;
        }

        // Reads where the feed was as taken answers it, unless a moment was taken already
        synchronized void readAsOf(Moment taken) {
            if (moment == null) {
                moment = taken;
            }
        }

        synchronized boolean hasMoment() {
            return moment != null;
        }

        // The answer, from the read in flight, or from a read started here when none is, with a WARN every
        // STILL_WAITING_FOR_A_POSITION_READ_EVERY while this waits for it
        Mono<Optional<Checkpoint>> answer() {
            return read(true);
        }

        // As answer(), for a read started before anything waits for it, so it logs no WARN that something still waits
        Mono<Optional<Checkpoint>> readAhead() {
            return read(false);
        }

        private Mono<Optional<Checkpoint>> read(boolean warnWhileWaiting) {
            return Mono.defer(() -> {
                final Sinks.One<Optional<Checkpoint>> started;
                final @Nullable Mono<Checkpoint> read;
                synchronized (this) {
                    @Nullable Optional<Checkpoint> answer = answered;
                    if (answer != null) {
                        return Mono.just(answer);
                    } else if (ended) {
                        return Mono.never();
                    }
                    Moment taken = requireNonNull(moment, "no moment taken for the read of where the feed was");
                    @Nullable Throwable threw = taken.threw();
                    if (threw != null) {
                        // answer() fails what waits with it, which reports it. readAhead() only starts a read.
                        if (warnWhileWaiting) {
                            taken.markReported();
                        }
                        return Mono.error(threw);
                    } else if (inFlight != null) {
                        started = inFlight;
                        read = null;
                    } else {
                        read = taken.read();
                        started = Sinks.one();
                        inFlight = started;
                    }
                }
                if (read != null) {
                    start(started, read);
                }
                if (!warnWhileWaiting) {
                    return started.asMono();
                }
                Disposable warnings = warnEvery(subscriptionId);
                return started.asMono().doFinally(__ -> warnings.dispose());
            });
        }

        private void start(Sinks.One<Optional<Checkpoint>> started, Mono<Checkpoint> read) {
            Disposable running = read.map(Optional::of)
                    .defaultIfEmpty(Optional.empty())
                    .subscribe(answer -> {
                        synchronized (this) {
                            answered = answer;
                            inFlight = null;
                            reading = null;
                        }
                        started.tryEmitValue(answer);
                    }, failure -> {
                        final long attempt;
                        synchronized (this) {
                            inFlight = null;
                            reading = null;
                            attempt = ++failedReads;
                        }
                        log.warn("Could not read where the feed was when subscription {} asked to start from the present, on attempt {}. It is read again before the subscription opens its feed.",
                                subscriptionId, attempt, failure);
                        started.tryEmitEmpty();
                    });
            final boolean endedMeanwhile;
            synchronized (this) {
                endedMeanwhile = ended;
                // A read that has ended already, on this thread, cleared inFlight
                if (!endedMeanwhile && inFlight == started) {
                    reading = running;
                }
            }
            if (endedMeanwhile) {
                running.dispose();
            }
        }

        // Cancels the read in flight, and starts no other. Logs what globalCheckpointAsOfNow() threw at WARN when
        // nothing read it, see Moment.unread.
        void end() {
            final @Nullable Disposable running;
            synchronized (this) {
                ended = true;
                running = reading;
                reading = null;
            }
            if (running != null) {
                running.dispose();
            }
            unread();
        }

        // Moment.unread, for the moment taken, if any
        void unread() {
            final @Nullable Moment taken;
            synchronized (this) {
                taken = moment;
            }
            if (taken != null) {
                taken.unread();
            }
        }
    }

    // One generation of a subscription this model drives. A resume makes a new one from the paused one, so each run
    // of the subscription has a writer and a signal of its own.
    private static final class InternalSubscription {
        final Disposable.Swap disposable;
        final AtomicReference<StartAt> currentStartAt;
        final @Nullable SubscriptionFilter filter;
        final Function<CloudEvent, Mono<Void>> action;
        // Retired with the generation. Registered under the id only for a generation that runs.
        final PositionWriter writer;
        // Completed once the feed is subscribed to, failed by a refusal or an error, or by the cancel or pause that
        // retires the generation before that
        final Sinks.Empty<Void> signal;
        final Mono<Void> started;
        // The signal that waitUntilStarted() of the subscribe or the resume that began this run of generations reads.
        // A start of this model returns no handle, so a generation it begins tells that it started, or a refusal or a
        // cancel, here too, where the caller still waits. The signal of the generation itself when nothing came before it.
        final Sinks.Empty<Void> heldSignal;
        // Where the feed was when this subscription was registered, read before any other call could find it, so
        // that a first run records it when nothing is stored, whichever generation starts. Null for a registration
        // with a start position of its own.
        final @Nullable Mono<Checkpoint> positionNow;
        // The same read for a subscription registered on a stopped model, which resolveStartAt compares with what is
        // stored instead of only writing it when nothing is. Holds the reason instead when that read could not answer,
        // which is what refuses the subscription when it is started. Null for one registered while running.
        final @Nullable Mono<Checkpoint> positionAtRegistration;
        // Where the feed was when a subscription from StartAt.now() was registered, which each start and resume begins
        // from until the first event, see readPresent. For a dynamic start position, where it was at the first start.
        // Shared by every generation of the subscription. Null for any other start position.
        final @Nullable PresentRead present;
        // Failed by a cancel of the id, which cancels the reads of where the feed is that this subscription and every
        // generation of it started, see capturePositionNow. A pause does not, since the generation a resume begins
        // still starts from them.
        final Sinks.Empty<Void> readsAbandoned;
        // The takeovers of deletes of the id that the subscribe took at the call, and that the earlier generations of
        // this run took and had neither kept for good nor given back when this generation replaced them, see
        // stillTakenOver
        final List<TakeOver> takenOverBefore;

        private InternalSubscription(Disposable.Swap disposable, AtomicReference<StartAt> currentStartAt, @Nullable SubscriptionFilter filter,
                                     Function<CloudEvent, Mono<Void>> action, Sinks.Empty<Void> signal, Mono<Void> started,
                                     Sinks.Empty<Void> heldSignal, @Nullable Mono<Checkpoint> positionNow,
                                     @Nullable Mono<Checkpoint> positionAtRegistration, @Nullable PresentRead present,
                                     Sinks.Empty<Void> readsAbandoned, List<TakeOver> takenOverBefore) {
            this.disposable = disposable;
            this.currentStartAt = currentStartAt;
            this.filter = filter;
            this.action = action;
            this.writer = new PositionWriter();
            this.writer.takenOverBefore = takenOverBefore;
            this.signal = signal;
            this.started = started;
            this.heldSignal = heldSignal;
            this.positionNow = positionNow;
            this.positionAtRegistration = positionAtRegistration;
            this.present = present;
            this.readsAbandoned = readsAbandoned;
            this.takenOverBefore = takenOverBefore;
        }
    }

    private static final class ReactorDurableSubscription implements Subscription {
        private final String subscriptionId;
        private final Mono<Void> started;

        private ReactorDurableSubscription(String subscriptionId, Mono<Void> started) {
            this.subscriptionId = subscriptionId;
            this.started = started;
        }

        @Override
        public String id() {
            return subscriptionId;
        }

        @Override
        public Mono<Void> waitUntilStarted() {
            return started;
        }
    }
}

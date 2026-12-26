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

package org.occurrent.subscription.api.blocking;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.GlobalCheckpointSource;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StartPositionAlreadyPinnedException;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.blocking.internal.ProcessLocalSubscriptions;
import org.occurrent.subscription.api.blocking.internal.StartPositionPin;
import org.occurrent.subscription.internal.LostStartHold;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * Wraps a subscription model so that subscribing only registers a subscription, and nothing starts until the
 * application asks for it with {@link #resumeSubscription(String)} or {@link #start(boolean)}. Use it to bring
 * subscriptions up behind a leader election or a health check, or in a test that chooses which subscriptions run.
 * <p>
 * The difference from stopping a model is where the withholding happens. A stopped model has already been handed every
 * subscription, so one that does not hold a new subscription paused while it is stopped can still deliver events.
 * This model hands the wrapped one nothing at all, so no lock is taken, no history is replayed and no feed is
 * opened until a subscription is started.
 * <p>
 * <b>Where a subscription starts from.</b> A subscription that has run before resumes from its stored checkpoint and
 * loses nothing. One that has never run has no checkpoint to resume from, and would otherwise start wherever the
 * wrapped model's default points at the moment it is started, silently skipping everything written since. Give this
 * model a position source and a checkpoint storage and it saves that position as the checkpoint when the subscription
 * is registered, instead of waiting until it starts. That way, starting a subscription late still delivers the events
 * written since registration instead of skipping them. Only a registration that asks for the default start position is
 * written, since that is the one a wrapped model reads a stored checkpoint for, so a registration naming a position of
 * its own still starts where it asked to. Two nodes registering the same subscription for the first time can still
 * race for the position that gets stored. A storage able to compare the two, such as the MongoDB storages this
 * library ships, resolves that race by which position is earlier rather than by which write reached storage first,
 * so both nodes end up agreeing on the earlier of the two and nothing is lost between them. A storage unable to
 * compare falls back to the older, narrower rule: a stored position already there when a registration checked for
 * one is taken without comparison, and one that only appeared afterwards is refused with
 * {@link StartPositionAlreadyPinnedException} unless it turns out to be the very position that registration read.
 * That refusal also covers a stored position this class cannot read back to compare, whether reading it failed or
 * found nothing. A single node reaches those last two on its own when its storage answers from somewhere that has not
 * seen the write. A position source that answers nothing refuses the registration too, with an
 * {@link IllegalStateException}, since there is then no position to hold it to. Without a position source and a
 * checkpoint storage, a first run starts from the moment it is started. See ADR 130.
 *
 * @see #stoppedByDefault(SubscriptionModel)
 */
@NullMarked
public final class ManualStartSubscriptionModel implements SubscriptionModel, SubscriptionModelWrapper, IntrospectableSubscriptions, CommitOrderedSubscriptions, RedeliveringSubscriptions {

    private final SubscriptionModel delegate;
    private final @Nullable GlobalCheckpointSource<@Nullable Checkpoint> positionSource;
    private final @Nullable CheckpointStorage checkpointStorage;

    private final ConcurrentMap<String, Registration> registrations = new ConcurrentHashMap<>();
    // Registration order. start(true) resumes the deferred subscriptions in this order, after the wrapped model has
    // resumed the ones it already holds paused, such as a subscription whose resume failed.
    private final List<String> registrationOrder = new CopyOnWriteArrayList<>();

    // NOT_STARTED and STOPPED both withhold a new registration, but only STOPPED is undone by resuming a
    // subscription. A model that has never been started keeps withholding the rest, which is what this class is for.
    private enum State {NOT_STARTED, RUNNING, STOPPED}

    private volatile State state = State.NOT_STARTED;
    private volatile boolean shutdown = false;

    // Orders subscribe's choice between withholding and passing through against the state transitions. Without it,
    // a registration can be stored as deferred just after start(true) walked past its claimed id, and then nothing
    // ever starts it.
    private final Object stateLock = new Object();

    private ManualStartSubscriptionModel(SubscriptionModel delegate, @Nullable GlobalCheckpointSource<@Nullable Checkpoint> positionSource,
                                         @Nullable CheckpointStorage checkpointStorage) {
        this.delegate = requireNonNull(delegate, SubscriptionModel.class.getSimpleName() + " cannot be null");
        this.positionSource = positionSource;
        this.checkpointStorage = checkpointStorage;
    }

    /**
     * A model that registers subscriptions without starting them. A subscription running for the first time will start
     * from wherever {@code delegate} starts by default at the moment it is started, so events written between
     * registration and that moment do not reach it. Use
     * {@link #stoppedByDefault(SubscriptionModel, GlobalCheckpointSource, CheckpointStorage)} to record the
     * position at registration instead.
     *
     * @param delegate The subscription model to register with once a subscription is started.
     */
    public static ManualStartSubscriptionModel stoppedByDefault(SubscriptionModel delegate) {
        return new ManualStartSubscriptionModel(delegate, null, null);
    }

    /**
     * A model that registers subscriptions without starting them, and records where a subscription running for the
     * first time will start from, so that starting it later still delivers the events written since registration
     * instead of skipping them.
     * <p>
     * The recorded position is pinned with {@link CheckpointWriteCondition#ifAbsent() ifAbsent()} at registration,
     * which only ever writes a subscription's very first checkpoint against nothing stored. A fence condition has
     * nothing to add to a write like that, so this factory takes no {@link CheckpointWriteVersionSource}
     * (see ADR 116).
     * <p>
     * Two nodes registering the same subscription id, minutes apart during a rolling deploy or close enough together
     * to overlap, both attempt this write, and only the first to reach storage succeeds. The node that loses asks
     * {@link CheckpointStorage#resolveFirstCheckpointRace(String, Checkpoint) checkpointStorage.resolveFirstCheckpointRace}
     * to settle the race by position instead, which a storage able to compare the two, such as the MongoDB storages
     * this library ships, does atomically with any write it calls for. Both nodes end up agreeing on whichever
     * position is earlier, so nothing between them is skipped and neither node sees an exception. A storage unable
     * to make that comparison, or a candidate {@code resolveFirstCheckpointRace} cannot make sense of, answers
     * empty, and this factory falls back to the narrower rule 0.33.0 shipped. A node that already finds a checkpoint
     * stored when it registers accepts it there, which costs it nothing as long as {@code positionSource} hands out
     * positions in the order it is asked for them, as the MongoDB subscription models do. A node whose write is
     * refused by a checkpoint that arrived only after it read whether one existed is refused in turn, with
     * {@link StartPositionAlreadyPinnedException}, unless reading that checkpoint back shows it holds the very
     * position this node read. Two positions read on different nodes cannot be ordered by this fallback, since
     * {@link Checkpoint} gives it no way to tell which is earlier, so accepting one would risk starting the
     * subscription past the events written between them and saying nothing about it. A checkpoint this fallback
     * cannot read back to compare, because reading it failed or found nothing, is refused for the weaker reason that
     * nothing here can show the two agree. One node reaches those two on its own, when its storage answers from
     * somewhere that has not seen the write, or retries a write whose answer it never heard. A refusal costs a
     * registration that fails and can be made again, and a node that registers again once a position is stored
     * takes it and starts. See ADR 130.
     * <p>
     * The same refusal applies to a registration this model hands straight to the wrapped model because it is
     * already running, so such a registration is dropped rather than started. That is the same answer as for a
     * registration this model withholds, which is what keeps the promise this factory makes independent of when
     * the model happened to be started.
     * <p>
     * A {@code positionSource} that answers {@code null} refuses the registration too, with an
     * {@link IllegalStateException}. That answer is how a source reports a problem it cannot resolve, so there is no
     * position to record and nothing to hold the registration to, and letting it through would start the subscription
     * from wherever the feed has reached once it is started rather than from where it was registered. The id is left
     * free, so registering again once the source can answer is what a node does. A subscription that already has a
     * checkpoint stored is not refused, since that checkpoint is where it starts and nothing would have been recorded
     * over it anyway. Use {@link #stoppedByDefault(SubscriptionModel)}, or a {@link StartAt} of your own, to register
     * without recording a position at all, neither of which carries the guarantee this factory makes.
     * <p>
     * The position is recorded only for a registration that asks for {@link StartAt#subscriptionModelDefault()},
     * since that is the one a wrapped model reads a stored checkpoint for. Registering with a position of your own,
     * or with {@link StartAt#now()}, writes nothing, so a replay you asked for stays a replay instead of becoming a
     * resume. A {@link StartAt#dynamic(java.util.function.Supplier) dynamic} start position is resolved at
     * registration to find out which of the two it is, layer by layer down the wrapped models, following what those
     * models do to the same position when the subscription starts. A layer answering with {@code null} leaves the
     * subscription to the model it wraps, so the next model down is asked, and the first answer that is not
     * {@code null} decides. A layer that answers
     * {@link SubscriptionModelWrapper#decidesWhereTheSubscriptionStarts()} with {@code false} is passed over, since
     * what the position resolves to under that layer's class decides something other than where the subscription
     * starts, and the model below it settles that instead. All of that happens before anything is read or written,
     * so a function that answers the first-run question by looking for a stored checkpoint sees what was stored
     * before this registration. The wrapped model still receives the {@code StartAt} the caller passed, whatever
     * those resolutions answered.
     * <p>
     * What decides this is the answer that position gives at registration. A dynamic one is allowed to answer
     * differently over the life of a subscription model, and a function that does so between registration and
     * start has a position recorded for a start that then reads none, or none recorded for a start that then
     * reads one. Answering the first-run question from the checkpoint storage is the shape
     * {@link StartAt#dynamic(java.util.function.Supplier)} names, and that one answers the same way here as it
     * does at start, unless the recorded position is itself what changes its answer.
     * <p>
     * When that walk ends with no position to record, each layer it asked is asked again under each class that layer
     * inherits from, stopping before {@link Object}, since a model resolves the position against a class literal of
     * its own and a subclass of it, including a proxy built by subclassing, is otherwise asked under a name
     * {@link StartAt.SubscriptionModelContext#hasSubscriptionModelType(Class)} does not match. A walk that ended on
     * its first ask has that one layer to ask again. The model default from any of those answers records the
     * position. A dynamic function therefore runs at most once for each layer the walk asked, plus at most once for
     * each class those layers inherit from when that second pass runs, on top of the calls it already gets when the
     * subscription starts. Two shapes are
     * still read differently here than the model that starts the subscription reads it. A layer that passes the
     * position down without deciding where the subscription starts and does not say so is asked all the same, and a
     * proxy that only implements a model's interfaces never shows that model's own class here, so a function naming
     * it exactly is not recognised through one. ADR 86 has what each costs a subscription.
     *
     * @param delegate          The subscription model to register with once a subscription is started.
     * @param positionSource    Supplies the position to record. Typically the innermost model, the one reading the feed.
     *                          Only {@link GlobalCheckpointSource#globalCheckpoint()} is called, so a caller can pass
     *                          anything that exposes it, such as a {@link CheckpointAwareSubscriptionModel}, without
     *                          this method demanding the full subscription model that happens to implement it.
     * @param checkpointStorage Where the recorded position is written, which must be the storage the wrapped models read.
     * @throws IllegalArgumentException If {@code checkpointStorage} does not
     *                                  {@link CheckpointStorage#evaluatesWriteConditions() evaluate write conditions}.
     *                                  The position recorded at registration is written with
     *                                  {@link CheckpointWriteCondition#ifAbsent() ifAbsent()}, so this model needs a
     *                                  storage that evaluates that condition.
     */
    public static ManualStartSubscriptionModel stoppedByDefault(SubscriptionModel delegate, GlobalCheckpointSource<@Nullable Checkpoint> positionSource,
                                                                CheckpointStorage checkpointStorage) {
        requireNonNull(positionSource, GlobalCheckpointSource.class.getSimpleName() + " cannot be null");
        requireNonNull(checkpointStorage, CheckpointStorage.class.getSimpleName() + " cannot be null");
        if (!checkpointStorage.evaluatesWriteConditions()) {
            throw new IllegalArgumentException("The start position recorded at registration is written with ifAbsent(), " +
                                               "so this model needs a checkpoint storage that evaluates that condition, " +
                                               "and " + checkpointStorage.getClass().getName() + " answers false to " +
                                               "evaluatesWriteConditions(). Use a storage that evaluates it, or " +
                                               ManualStartSubscriptionModel.class.getSimpleName() +
                                               ".stoppedByDefault(SubscriptionModel), which records no position at all.");
        }
        return new ManualStartSubscriptionModel(delegate, positionSource, checkpointStorage);
    }

    /**
     * Register a subscription. While this model is withholding, nothing is passed to the wrapped model and the returned
     * {@link Subscription} is a placeholder standing for the registration. Its {@code waitUntilStarted} answers
     * {@code false} straight away, since the subscription has not started and will not until you ask. Once the
     * subscription is started, {@link #resumeSubscription(String)} returns the wrapped model's own subscription, which
     * is the handle to wait on.
     *
     * @throws DuplicateSubscriptionIdException          If {@code subscriptionId} is already registered.
     * @throws StartPositionAlreadyPinnedException       If this model records start positions, a position was
     *                                                   stored for this subscription id while the registration was
     *                                                   under way, and it could not be confirmed to be the one this
     *                                                   registration read, whether it differed, read back as
     *                                                   nothing, or could not be read. The id is left free, so
     *                                                   registering it again is what a node does once a position
     *                                                   is stored. Withheld and passed-through registrations
     *                                                   answer the same way.
     * @throws IllegalStateException                     If this model records start positions and the position source
     *                                                   answered nothing, which is how it reports a problem it cannot
     *                                                   resolve. The id is left free, so registering it again once
     *                                                   the source can answer is what a node does.
     */
    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, filter, startAt, action, false);
    }

    /**
     * Registers the subscription without starting it, as {@link #subscribe(String, SubscriptionFilter, StartAt, Consumer)}
     * does before this model is started, whether or not it runs, so the wrapped model gets nothing until
     * {@link #resumeSubscription(String)} or {@link #start(boolean) start(true)} starts it. The start position is
     * recorded as {@code subscribe(..)} records it.
     */
    @Override
    public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        return subscribe(subscriptionId, filter, startAt, action, true);
    }

    private Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, boolean holdPaused) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        requireNonNull(startAt, StartAt.class.getSimpleName() + " cannot be null");
        requireNonNull(action, "Action cannot be null");
        if (shutdown) {
            throw new IllegalStateException(ManualStartSubscriptionModel.class.getSimpleName() + " is shutdown");
        }

        Registration.Starting starting = claim(subscriptionId);
        try {
            // Pinned before taking the lock, so a slow position source or storage write cannot block start(boolean),
            // and before the registration becomes visible to it, so a resumeSubscription racing in right after
            // cannot get there before the pin does and let the wrapped model capture its own, later position
            // instead. That ordering requirement holds regardless of whether this registration ends up deferred or
            // live, which is why the pin happens here rather than only on the deferred path.
            pinStartPosition(subscriptionId, startAt);
            synchronized (stateLock) {
                if (holdPaused || state != State.RUNNING) {
                    // Replaced rather than put, so a cancelSubscription since the claim stays cancelled. Nothing reached
                    // the wrapped model on this path, so a cancelled claim only frees the id
                    Registration.Deferred deferred = new Registration.Deferred(starting.slot(), filter, startAt, action, LostStartHold.isAsked());
                    if (!registrations.replace(subscriptionId, starting, deferred)) {
                        endCancelledStart(subscriptionId, starting.slot(), false);
                    }
                    return new DeferredSubscription(subscriptionId, starting.slot());
                }
            }
            Subscription subscription = delegate.subscribe(subscriptionId, filter, startAt, action);
            keepUnlessCancelled(subscriptionId, starting, subscription);
            return subscription;
        } catch (RuntimeException e) {
            forgetAfterAFailedStart(subscriptionId, starting, e);
            throw e;
        }
    }

    /**
     * Start a registered subscription, or resume one the wrapped model has paused. Returns the wrapped model's
     * subscription, so waiting on it waits for the real thing.
     * <p>
     * After {@link #stop()}, resuming one subscription also ends what {@code stop()} did to this model. From then on
     * {@link #isRunning()} returns what the wrapped model's {@code isRunning()} returns, and this model hands a
     * subscription registered after that to the wrapped model rather than holding it back. Whether that subscription
     * runs is up to the wrapped model. A stopped {@code CompetingConsumerSubscriptionModel} holds a competing
     * subscription paused until its next {@code start(..)}, and runs one that does not compete when the model it wraps
     * runs. Its {@code isRunning()} returns {@code false} until that {@code start(..)} in both cases. Every other
     * subscription {@code stop()} paused stays paused until it too is resumed. On a model that has never been started,
     * resuming one subscription starts only that one and the rest keep waiting.
     * <p>
     * A registration that throws as it is started can be started again. When the wrapped model took the subscription
     * and then threw as it was asked to resume it, the subscription stays with the wrapped model, so calling this again
     * resumes it there. After {@link #start(boolean) start(true)}, the wrapped model's own {@code start(true)} resumes it.
     *
     * @throws UnknownSubscriptionException       If neither this model nor the wrapped model has that subscription.
     * @throws SubscriptionAlreadyRunningException If the subscription is already running, including when another
     *                                             thread started this registration first.
     */
    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        Registration registration = registrations.get(subscriptionId);
        // Another thread is between claiming this registration and subscribing it, so the wrapped model does not have
        // the id yet and would answer that it knows nothing about it. Answer for the registration this model holds.
        if (registration instanceof Registration.Starting) {
            throw new SubscriptionAlreadyRunningException(subscriptionId,
                    "Subscription " + subscriptionId + " is already being started by another thread.");
        }
        // Cancelled, and the wrapped model may not have withdrawn it yet, so it is not resumed there
        if (registration instanceof Registration.Cancelled) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
        if (!(registration instanceof Registration.Deferred deferred)) {
            Subscription subscription = delegate.resumeSubscription(subscriptionId);
            reopenAfterStop();
            return subscription;
        }
        Subscription started = startDeferred(subscriptionId, deferred);
        if (started == null) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
        return started;
    }

    // Returns null when the registration was cancelled or replaced, so this start did not happen, and every
    // withdrawal this start ran succeeded. Every failure of the wrapped model, and of a withdrawal, is thrown,
    // whatever its type.
    private @Nullable Subscription startDeferred(String subscriptionId, Registration.Deferred deferred) {
        // Claim it before touching the wrapped model, so two threads starting the same subscription cannot both subscribe.
        Registration.Starting starting = new Registration.Starting(deferred.slot());
        if (!registrations.replace(subscriptionId, deferred, starting)) {
            if (!holdsSlot(subscriptionId, deferred.slot())) {
                return null;
            }
            throw new SubscriptionAlreadyRunningException(subscriptionId,
                    "Subscription " + subscriptionId + " is already being started by another thread.");
        }

        final Subscription subscribed;
        final boolean heldPaused;
        try {
            Supplier<Subscription> subscribe = () -> delegate.subscribe(subscriptionId, deferred.filter(), deferred.startAt(), deferred.action());
            if (deferred.holdALostStart()) {
                LostStartHold.Answer<Subscription> answer = LostStartHold.askedDuringCall(subscribe);
                subscribed = answer.result();
                heldPaused = answer.heldPaused();
            } else {
                subscribed = subscribe.get();
                heldPaused = false;
            }
        } catch (Throwable e) {
            // Put it back so a subscription that failed to start can be started again, unless it was cancelled meanwhile
            if (!registrations.replace(subscriptionId, starting, deferred)) {
                withdrawIfCancelledDuringTheStart(subscriptionId, starting.slot(), e);
            }
            throw e;
        }
        // Subscribing to a stopped model registers a paused subscription rather than a running one, so this is what
        // makes starting work after stop(). Without it the caller is handed a subscription that never delivers. A model
        // that held a lost start paused in the subscribe paused it on purpose, and a resume would only refuse it again.
        // Resumed while the slot is still starting. pauseSubscription(..) refuses a starting slot, so the only pause
        // opened here is the one the subscribe made, and a cancel in between keeps the id reserved, so this resume
        // cannot reach a replacement.
        final Subscription subscription;
        try {
            subscription = !heldPaused && delegate.isPaused(subscriptionId) ? delegate.resumeSubscription(subscriptionId) : subscribed;
        } catch (RuntimeException e) {
            // Kept, since the wrapped model has the subscription, so the next resumeSubscription(..) or start(true)
            // resumes it there rather than calling a subscribe the wrapped model would refuse as a duplicate
            try {
                keepUnlessCancelled(subscriptionId, starting, subscribed);
            } catch (RuntimeException withdrawal) {
                e.addSuppressed(withdrawal);
            }
            throw e;
        }
        if (!keepUnlessCancelled(subscriptionId, starting, subscribed)) {
            return null;
        }
        reopenAfterStop();
        return subscription;
    }

    /**
     * @see SubscriptionModelLifeCycle#pauseSubscription(String)
     */
    @Override
    public void pauseSubscription(String subscriptionId) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        if (isWithheld(subscriptionId)) {
            throw new SubscriptionNotRunningException(subscriptionId,
                    "Subscription " + subscriptionId + " is not running, it is registered but has not been started.");
        }
        delegate.pauseSubscription(subscriptionId);
    }

    /**
     * @see CancellableSubscriptions#cancelSubscription(String)
     */
    @Override
    public void cancelSubscription(String subscriptionId) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        // An id with no registration here is reserved too, since the wrapped model may hold a subscription this model
        // never registered, so a subscribe of the id cannot install one there before this cancel arrives and removes it
        boolean[] afterTheStart = new boolean[1];
        Registration.Cancelled reservation = (Registration.Cancelled) registrations.compute(subscriptionId, (id, registration) -> {
            Registration.Cancelled cancelled;
            if (registration == null) {
                cancelled = Registration.Cancelled.ofAnUnregisteredId();
            } else if (registration instanceof Registration.Cancelled existing) {
                cancelled = existing;
            } else {
                cancelled = new Registration.Cancelled(registration.slot(), registration instanceof Registration.Starting);
            }
            afterTheStart[0] = cancelled.enterCancel();
            return cancelled;
        });
        registrationOrder.remove(subscriptionId);
        // Cancelled here also while a start is in flight, in case the wrapped model already has it. The thread
        // starting it withdraws it again once its own call returns
        cancelInTheWrappedModel(subscriptionId, reservation, afterTheStart[0]);
    }

    /**
     * Stop the wrapped model, and withhold again, so a subscription registered after this point also waits to be
     * started, until {@link #start(boolean)} or {@link #resumeSubscription(String)} is called.
     */
    @Override
    public void stop() {
        synchronized (stateLock) {
            state = State.STOPPED;
        }
        delegate.stop();
    }

    /**
     * Starts the wrapped model and, when resumeSubscriptionsAutomatically is true, starts the withheld subscriptions in the order they were registered. A subscription whose resumeSubscription call failed is already held paused by the wrapped model, so it comes up first, before the withheld ones.
     * <p>
     * With {@code start(true)} the caller asks for every subscription to start, so one faulty subscription must not hold
     * back the healthy ones. A {@link RuntimeException} from the wrapped model's {@code start(true)}, or from a withheld
     * subscription, doesn't stop the withheld ones from being tried, and this model counts as started either way.
     * Afterwards the first such exception is thrown with the later ones added as suppressed, so the wrapped model's
     * comes first. A withheld subscription that failed to start stays registered unless it was cancelled meanwhile, so
     * {@code start(true)} or {@link #resumeSubscription(String)} tries it again. An {@link Error} is thrown at once,
     * with the earlier failures added as suppressed.
     * <p>
     * {@code start(false)} starts no withheld subscription, it only lets new ones through. An exception from the wrapped
     * model's {@code start(false)} is therefore thrown before this model's state changes, so a model that was not
     * started, or was stopped, goes on withholding what is subscribed afterwards.
     *
     * @see SubscriptionModelLifeCycle#start(boolean)
     */
    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        // Unconditional, so a subscription the wrapped model has paused is resumed even when that model is already
        // running. Guarding on isRunning() was only ever working around a model that refused a second start.
        List<RuntimeException> failures = new ArrayList<>();
        try {
            delegate.start(resumeSubscriptionsAutomatically);
        } catch (RuntimeException e) {
            // start(false) only lets new subscriptions through, so the state stays as it was when the wrapped model
            // can't start. start(true) asks for every subscription, so the deferred ones are still tried
            if (!resumeSubscriptionsAutomatically) {
                throw e;
            }
            failures.add(e);
        }
        synchronized (stateLock) {
            state = State.RUNNING;
        }
        if (resumeSubscriptionsAutomatically) {
            // Nothing new can be stored as deferred once the transition above is taken, so this walk sees every
            // deferred registration, and a registration racing this method starts itself when it sees the running
            // state. A RuntimeException is collected and the walk goes on, so one faulty subscription doesn't block
            // the ones registered after it.
            for (String subscriptionId : registrationOrder) {
                if (registrations.get(subscriptionId) instanceof Registration.Deferred deferred) {
                    try {
                        startDeferred(subscriptionId, deferred);
                    } catch (RuntimeException e) {
                        failures.add(e);
                    } catch (Error e) {
                        failures.forEach(e::addSuppressed);
                        throw e;
                    }
                }
            }
        }
        throwFirstWithTheRestSuppressed(failures);
    }

    private static void throwFirstWithTheRestSuppressed(List<RuntimeException> failures) {
        if (failures.isEmpty()) {
            return;
        }
        RuntimeException first = failures.get(0);
        // The wrapped model may throw one instance twice, which addSuppressed refuses to add to itself
        failures.stream().filter(failure -> failure != first).forEach(first::addSuppressed);
        throw first;
    }

    /**
     * @return {@code true} when this model is started and the wrapped model's {@code isRunning()} returns {@code true}.
     * Before this model is started it returns {@code false}, even though the wrapped model may be running, because
     * nothing of its own has been handed to it yet. After {@link #stop()} it returns {@code false} until
     * {@link #start(boolean)} or {@link #resumeSubscription(String)} is called. Over a
     * {@code CompetingConsumerSubscriptionModel} it stays {@code false} after such a resume, until the next
     * {@code start(boolean)}, since that model returns {@code false} after its own {@code stop()} until then.
     */
    @Override
    public boolean isRunning() {
        return state == State.RUNNING && delegate.isRunning();
    }

    /**
     * @see SubscriptionModelLifeCycle#isRunning(String)
     */
    @Override
    public boolean isRunning(String subscriptionId) {
        return !isWithheld(subscriptionId) && !isCancelled(subscriptionId) && delegate.isRunning(subscriptionId);
    }

    /**
     * @return {@code true} for a subscription that is registered but not started, so that a caller starting everything
     * that is paused finds it.
     */
    @Override
    public boolean isPaused(String subscriptionId) {
        if (shutdown) {
            return false;
        }
        return isWithheld(subscriptionId) || !isCancelled(subscriptionId) && delegate.isPaused(subscriptionId);
    }

    /**
     * @see IntrospectableSubscriptions#subscriptionIds()
     */
    @Override
    public Set<String> subscriptionIds() {
        Set<String> ids = new HashSet<>();
        Set<String> cancelled = new HashSet<>();
        registrations.forEach((id, registration) -> (registration instanceof Registration.Cancelled ? cancelled : ids).add(id));
        IntrospectableSubscriptions.findIn(delegate)
                .map(IntrospectableSubscriptions::subscriptionIds)
                .ifPresent(ids::addAll);
        ids.removeAll(cancelled);
        return Set.copyOf(ids);
    }

    /**
     * @see SubscriptionModelWrapper#getWrappedSubscriptionModel()
     */
    @Override
    public SubscriptionModel getWrappedSubscriptionModel() {
        return delegate;
    }

    /**
     * What the delegate answers, and {@code false} when it doesn't declare it. This model hands each action to the
     * delegate unchanged. Without a position source, a first run starts where the delegate's default points when it is
     * started, so earlier events count from that start and not from the registration.
     */
    @Override
    public boolean deliversEveryEventInCommitOrder() {
        return CommitOrderedSubscriptions.findIn(delegate).map(CommitOrderedSubscriptions::deliversEveryEventInCommitOrder).orElse(false);
    }

    /**
     * What the delegate answers, and {@code false} when it doesn't declare it. This model hands each action to the
     * delegate unchanged.
     */
    @Override
    public boolean redeliversAnAttemptNotMade() {
        return RedeliveringSubscriptions.findIn(delegate).map(RedeliveringSubscriptions::redeliversAnAttemptNotMade).orElse(false);
    }

    /**
     * Empty for {@link RedeliveringSubscriptions} when the delegate doesn't declare it, as {@code DurableSubscriptionModel}
     * and the catch-up models answer, so this model is found to declare it only when the delegate does. A delegate that
     * keeps no history, such as an {@code InMemorySubscriptionModel}, is answered for too, since starting a subscription
     * by hand adds none.
     */
    @Override
    public <T extends SubscriptionModelCapability> Optional<T> capability(Class<T> type) {
        if (type == RedeliveringSubscriptions.class && RedeliveringSubscriptions.findIn(delegate).isEmpty()) {
            return Optional.empty();
        }
        if (type == ProcessLocalSubscriptions.class) {
            return delegate.capability(type);
        }
        return RedeliveringSubscriptions.super.capability(type);
    }

    /**
     * This model resolves the start position to work out whether to record one when a subscription is registered. The
     * wrapped model receives the caller's own {@link StartAt} and resolves it under its own class, so where the
     * subscription starts is settled there rather than here.
     *
     * @return {@code false}
     * @see SubscriptionModelWrapper#decidesWhereTheSubscriptionStarts()
     */
    @Override
    public boolean decidesWhereTheSubscriptionStarts() {
        return false;
    }

    /**
     * @see SubscriptionModelLifeCycle#shutdown()
     */
    @Override
    public void shutdown() {
        shutdown = true;
        registrations.clear();
        registrationOrder.clear();
        delegate.shutdown();
    }

    @Override
    public String toString() {
        return ManualStartSubscriptionModel.class.getSimpleName() + "[delegate=" + delegate + ", state=" + state
                + ", registrations=" + registrations + ", pinsStartPosition=" + (positionSource != null) + "]";
    }

    // Resuming a subscription makes the wrapped model report itself running again, so this one must not disagree
    // while one of its own subscriptions is delivering. Nothing to undo when it was never started.
    private void reopenAfterStop() {
        synchronized (stateLock) {
            if (state == State.STOPPED) {
                state = State.RUNNING;
            }
        }
    }

    private Registration.Starting claim(String subscriptionId) {
        Registration.Starting starting = new Registration.Starting(new Slot());
        Registration existing = registrations.putIfAbsent(subscriptionId, starting);
        if (existing instanceof Registration.Cancelled) {
            throw new DuplicateSubscriptionIdException(subscriptionId, "Subscription id " + subscriptionId
                    + " was cancelled and the wrapped subscription model has not withdrawn it yet. Subscribing again with it once that is done is accepted.");
        }
        if (existing != null) {
            throw new DuplicateSubscriptionIdException(subscriptionId);
        }
        registrationOrder.add(subscriptionId);
        return starting;
    }

    private void forgetAfterAFailedStart(String subscriptionId, Registration.Starting starting, RuntimeException failure) {
        boolean[] forgotten = new boolean[1];
        registrations.computeIfPresent(subscriptionId, (id, existing) -> {
            if (!starting.equals(existing)) {
                return existing;
            }
            // Removed while the map still holds the id. Once it's free a replacement can claim it, and a removal by id
            // would then take the replacement out of the startup queue
            registrationOrder.remove(id);
            forgotten[0] = true;
            return null;
        });
        if (!forgotten[0]) {
            withdrawIfCancelledDuringTheStart(subscriptionId, starting.slot(), failure);
        }
    }

    // A failed start may still have left something in the wrapped model, so a cancel during it withdraws it before
    // the id is freed. The withdrawal's own failure is added to the failure of the start, which is the one thrown
    private void withdrawIfCancelledDuringTheStart(String subscriptionId, Slot slot, Throwable failure) {
        try {
            endCancelledStart(subscriptionId, slot, true);
        } catch (RuntimeException withdrawal) {
            failure.addSuppressed(withdrawal);
        }
    }

    // A cancelSubscription while the wrapped model subscribed found nothing there to cancel, so the subscription it
    // made is withdrawn here instead of being kept for an id that is gone. The id stays reserved for this slot until
    // then, so the withdrawal cannot reach a later subscription with the same id
    private boolean keepUnlessCancelled(String subscriptionId, Registration.Starting starting, Subscription subscription) {
        if (registrations.replace(subscriptionId, starting, new Registration.Live(starting.slot(), subscription))) {
            return true;
        }
        endCancelledStart(subscriptionId, starting.slot(), true);
        return false;
    }

    // The reservation cannot be freed while the start is in flight, so on the first call it is the one of this slot,
    // unless shutdown() cleared it. A second call for a failure handled twice may find the id freed or taken by a
    // later subscription, and then does not call the wrapped model.
    private void endCancelledStart(String subscriptionId, Slot slot, boolean reachedTheWrappedModel) {
        if (!(registrations.get(subscriptionId) instanceof Registration.Cancelled reservation) || reservation.slot() != slot) {
            return;
        }
        if (!reservation.endStart(reachedTheWrappedModel)) {
            return;
        }
        if (reachedTheWrappedModel) {
            cancelInTheWrappedModel(subscriptionId, reservation, true);
        } else {
            freeIfDone(subscriptionId, reservation);
        }
    }

    // The caller has entered the reservation. A failure reaches the caller and keeps the id reserved unless another
    // cancel withdrew it after the start
    private void cancelInTheWrappedModel(String subscriptionId, Registration.Cancelled reservation, boolean afterTheStart) {
        boolean succeeded = false;
        try {
            delegate.cancelSubscription(subscriptionId);
            succeeded = true;
        } finally {
            reservation.exitCancel(afterTheStart, succeeded);
            freeIfDone(subscriptionId, reservation);
        }
    }

    // In the map's compute for the id, so a cancel entering the reservation at the same time keeps it
    private void freeIfDone(String subscriptionId, Registration.Cancelled reservation) {
        registrations.computeIfPresent(subscriptionId, (id, registration) -> registration == reservation && reservation.done() ? null : registration);
    }

    private boolean isWithheld(String subscriptionId) {
        Registration registration = registrations.get(subscriptionId);
        return registration instanceof Registration.Deferred || registration instanceof Registration.Starting;
    }

    private boolean isCancelled(String subscriptionId) {
        return registrations.get(subscriptionId) instanceof Registration.Cancelled;
    }

    // False once the registration of this slot was cancelled, or replaced by a later one with the same id
    private boolean holdsSlot(String subscriptionId, Slot slot) {
        Registration registration = registrations.get(subscriptionId);
        return registration != null && !(registration instanceof Registration.Cancelled) && registration.slot() == slot;
    }

    // The guards decide whether this registration records a position and which one. StartPositionPin writes it and
    // settles a race with another node, see ADR 130.
    private void pinStartPosition(String subscriptionId, StartAt startAt) {
        if (positionSource == null || checkpointStorage == null) {
            return;
        }
        // Only the model default reads a stored checkpoint further down, so writing for any other position would
        // store a checkpoint nothing starts from, over a subscription the caller asked to replay. Resolved before
        // the read below, because a function answering the first-run question from this same storage must not find
        // this registration's own write.
        if (!startsAtTheModelDefault(startAt)) {
            return;
        }
        // Read before the position is captured, which is what tells a checkpoint that was already there apart from
        // one that arrived during this registration. The first was written before this capture, so starting from it
        // skips nothing while the source hands out positions in the order it is asked for them. The second can be a
        // later position than this node's own.
        boolean checkpointAlreadyExisted = checkpointStorage.exists(subscriptionId);
        @Nullable Checkpoint positionToPin = positionSource.globalCheckpoint();
        if (positionToPin == null) {
            // Answering null is how the source reports a problem it cannot resolve, so there is no position to record
            // and nothing to hold this registration to. Letting it through would start the subscription from wherever
            // the feed has reached once it is started, skipping everything written while it waited, which is the whole
            // of what recording at registration is for. A checkpoint that was already there is where the subscription
            // starts and nothing would have been recorded over it anyway, so that one is left alone.
            if (checkpointAlreadyExisted) {
                return;
            }
            throw positionSourceAnsweredNothing(subscriptionId);
        }
        StartPositionPin.pin(checkpointStorage, subscriptionId, checkpointAlreadyExisted, positionToPin);
    }

    // No original throwable to carry here, since answering nothing is how the source reports a problem it cannot
    // resolve, so this is what names the subscription and the way past it.
    private IllegalStateException positionSourceAnsweredNothing(String subscriptionId) {
        return new IllegalStateException("The position source " + requireNonNull(positionSource).getClass().getName() +
                                         " answered nothing when asked for the current position while registering subscription " +
                                         subscriptionId + ", which is how it reports a problem it cannot resolve, and no " +
                                         "checkpoint is stored for it either, so the registration is refused rather than " +
                                         "started from wherever the feed has reached by then, which would skip whatever " +
                                         "was written while it waited. Register again once the source can answer, " +
                                         "or use " + ManualStartSubscriptionModel.class.getSimpleName() +
                                         ".stoppedByDefault(SubscriptionModel), or a StartAt of your own, neither of which " +
                                         "records a position and neither of which carries such a guarantee.");
    }

    // Asks the question the way the wrapped models answer it when the subscription starts. Each layer resolves the
    // position for itself, and a layer answering with nothing leaves the subscription to the model it wraps, so the
    // answer that decides this is the first one a layer gives. Asking only the outermost model would read the start
    // position the annotations build, which answers with nothing for a catch-up layer, as a registration with no
    // position to record, and the durable model below it would then record one when the subscription starts.
    // A layer whose own resolution decides something other than where the subscription starts is not asked, since
    // the model below it settles that instead.
    private boolean startsAtTheModelDefault(StartAt startAt) {
        List<Class<?>> layersAsked = new ArrayList<>();
        SubscriptionModel model = delegate;
        while (true) {
            if (decidesWhereTheSubscriptionStarts(model)) {
                Class<?> modelType = model.getClass();
                layersAsked.add(modelType);
                @Nullable StartAt startAtToUse = startAt.get(new SubscriptionModelContext(modelType));
                if (startAtToUse != null && startAtToUse.isDefault()) {
                    return true;
                }
                if (startAtToUse != null) {
                    break;
                }
            }
            if (!(model instanceof SubscriptionModelWrapper wrapper)) {
                break;
            }
            model = wrapper.getWrappedSubscriptionModel();
        }
        // Nothing to record according to the walk above, and a model resolves the position against a class literal of
        // its own, so a subclass of a model, or a proxy standing in for one, was asked under a name that
        // hasSubscriptionModelType does not match, since that method compares for equality. Every class each layer
        // inherits from is asked before settling on recording nothing.
        return layersAsked.stream().anyMatch(modelType -> aClassItInheritsAnswersTheModelDefault(startAt, modelType));
    }

    private static boolean decidesWhereTheSubscriptionStarts(SubscriptionModel model) {
        return !(model instanceof SubscriptionModelWrapper wrapper) || wrapper.decidesWhereTheSubscriptionStarts();
    }

    // Object is left out since no subscription model resolves its start position against it. A proxy built by
    // java.lang.reflect.Proxy is asked under Proxy and a record under Record, which no start position Occurrent
    // builds answers for.
    private boolean aClassItInheritsAnswersTheModelDefault(StartAt startAt, Class<?> modelType) {
        for (Class<?> type = modelType.getSuperclass(); type != null && type != Object.class; type = type.getSuperclass()) {
            @Nullable StartAt startAtToUse = startAt.get(new SubscriptionModelContext(type));
            if (startAtToUse != null && startAtToUse.isDefault()) {
                return true;
            }
        }
        return false;
    }

    // Every registration holds the slot of the subscribe that claimed the id. A thread acting for one slot only
    // replaces registrations of that slot, so a call that unwinds after its subscription was cancelled cannot attach
    // to, resume or cancel a later subscription with the same id
    private sealed interface Registration {
        Slot slot();

        // holdALostStart keeps a hold that the deferred subscribe asked for through LostStartHold, for the subscribe
        // that start(true) or resumeSubscription(..) makes in the wrapped model once that call has returned
        record Deferred(Slot slot, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action, boolean holdALostStart) implements Registration {
        }

        record Starting(Slot slot) implements Registration {
        }

        record Live(Slot slot, Subscription subscription) implements Registration {
        }

        // Keeps the id reserved after a cancel until the start of this slot has returned, no call to the wrapped
        // model's cancelSubscription for this slot is still running, and one such call made after the start returned
        // succeeded. A cancel that is slow to reach the wrapped model therefore cannot cancel a later subscription
        // with the same id, and a withdrawal that threw keeps the id reserved for the next cancelSubscription to try
        // again. Compared by identity, so a thread only frees the reservation it saw. A reservation for an id with no
        // registration here is freed once its cancels have returned, also when they threw, since nothing registered
        // here waits to be withdrawn and a failed cancel of an id this model never had must not keep the id from use.
        final class Cancelled implements Registration {
            private final Slot slot;
            private final boolean ofAnUnregisteredId;
            private boolean startInFlight;
            private int cancelsInFlight;
            private boolean withdrawn;

            Cancelled(Slot slot, boolean startInFlight) {
                this(slot, startInFlight, false);
            }

            private Cancelled(Slot slot, boolean startInFlight, boolean ofAnUnregisteredId) {
                this.slot = slot;
                this.startInFlight = startInFlight;
                this.ofAnUnregisteredId = ofAnUnregisteredId;
            }

            static Cancelled ofAnUnregisteredId() {
                return new Cancelled(new Slot(), false, true);
            }

            @Override
            public Slot slot() {
                return slot;
            }

            // Called inside the map's compute for the id, so no cancel enters a reservation that is already freed.
            // Answers whether the start had returned, since only a withdrawal after it can count.
            synchronized boolean enterCancel() {
                cancelsInFlight++;
                return !startInFlight;
            }

            synchronized void exitCancel(boolean afterTheStart, boolean succeeded) {
                cancelsInFlight--;
                withdrawn |= afterTheStart && (succeeded || ofAnUnregisteredId);
            }

            // A start that reached the wrapped model enters its own withdrawal in the same step, so a cancel that
            // finishes in between cannot free the id first. Answers false when the start had already ended, so a
            // start withdraws once even when its failure is handled twice.
            synchronized boolean endStart(boolean reachedTheWrappedModel) {
                if (!startInFlight) {
                    return false;
                }
                startInFlight = false;
                if (reachedTheWrappedModel) {
                    cancelsInFlight++;
                } else {
                    withdrawn = true;
                }
                return true;
            }

            synchronized boolean done() {
                return !startInFlight && cancelsInFlight == 0 && withdrawn;
            }

            @Override
            public String toString() {
                return "Cancelled";
            }
        }
    }

    // Compared by identity, one per claimed id
    private static final class Slot {
    }

    // Stands for a registration that has not been started. It answers at once instead of waiting out the timeout,
    // because nothing changes until the application starts the subscription, and waiting would hang every caller that
    // uses the no-argument waitUntilStarted(). Once the registration it was returned for is live it answers for that
    // subscription, and after a cancel it answers false for good, whatever is later registered under the same id
    private final class DeferredSubscription implements Subscription {
        private final String id;
        private final Slot slot;

        private DeferredSubscription(String id, Slot slot) {
            this.id = id;
            this.slot = slot;
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public boolean waitUntilStarted(Duration timeout) {
            return registrations.get(id) instanceof Registration.Live live && live.slot() == slot && live.subscription().waitUntilStarted(timeout);
        }

        @Override
        public String toString() {
            return "DeferredSubscription{id='" + id + "'}";
        }
    }
}

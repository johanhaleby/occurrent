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

import org.occurrent.dsl.saga.internal.SagaExecutionSupport;

import java.time.Duration;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Tuning for a {@link SagaRunner}: how often it polls its state store for due timers, how many due instances it fires per
 * poll, and how many times it retries a compare-and-set save that lost to a concurrent write before giving up.
 * <p>
 * {@code maxCasAttempts} also bounds dispatch amplification: because commands are dispatched before the save and a lost
 * compare-and-set retries the whole step, a single input can re-dispatch its entire command list up to
 * {@code maxCasAttempts} times. However, a timer retry re-checks if the timer is still due against the reloaded envelope
 * before dispatching, which fences out stale timers and limits realistic amplification to roughly the number of competing
 * nodes, not the full {@code maxCasAttempts}. Command receivers must be idempotent and tolerate that multiplicity, not
 * merely at-least-once delivery.
 *
 * @param timerPollInterval    how often to poll for due timers
 * @param timerBatchLimit      the maximum number of due instances fired per poll
 * @param maxCasAttempts       the maximum compare-and-set attempts for one input before failing, also the maximum number
 *                             of times that input's commands can be re-dispatched
 * @param redeliveryDetection  what to do with an event the runner cannot recognise a redelivery of
 * @param reorderWindow        how far behind the highest version it has applied of the same event type an event of a
 *                             stream still has to be to be skipped, at least 1 and 256 by default. A feed that can
 *                             deliver one stream's events of one type out of order, such as a broker consumer with
 *                             several messages in flight, hands a saga version 7 before version 6, and the saga applies
 *                             6 instead of taking it for a redelivery. An event fewer versions behind than this is
 *                             applied unless the saga has applied that version already, and one this many versions
 *                             behind or more is skipped with a warning, unless it failed in the saga. A failed version is
 *                             recorded as pending on the instance and applied when it arrives again however far behind
 *                             it is. Nothing drops a pending version, and the saga logs a warning when a failure takes
 *                             one stream's pending versions of one type past this window. A version that did not fail and is
 *                             delivered more than this far behind, by a feed that reorders that deeply, is
 *                             indistinguishable from a redelivery and is lost. Each instance remembers up to this many
 *                             applied versions per stream and event type, so the state it stores grows with the number
 * @param quarantineAfter      how long one event has to keep failing before its instance can be quarantined on it,
 *                             or empty to never quarantine. {@link #defaults()} quarantines after five minutes, and
 *                             {@link #disableQuarantine()} turns quarantine off. Reaching the budget is not
 *                             enough on its own, and {@link org.occurrent.dsl.saga.SagaStatus#QUARANTINED} lists what
 *                             else has to hold. When it is empty the saga keeps rethrowing for as long as the subscription model offers the event
 *                             again, which is what every version up to 0.33.0 did.
 *                             Each failing event keeps its own clock, so a second event that starts failing is measured
 *                             from its own first failure, and an event that fails again after it was parked is measured
 *                             from when it first failed. It covers everything
 *                             after the saga has worked out which instance the event belongs to, through to the store
 *                             saving the result, and an {@code Error} counts like a {@code RuntimeException}, with
 *                             {@link OutOfMemoryError} the one exclusion, since that is the process failing rather than
 *                             this instance's work. A delivery that fails before the saga can work out which instance
 *                             it belongs to is never let past, because acknowledging it would lose it, so it is
 *                             refused on every redelivery regardless of this setting, and the repeated ERROR that
 *                             refusal logs is paced on this budget when it is set and on a fixed five-minute interval
 *                             when it is not
 * @param keepEventsBeforeTheStart whether an event that reaches an instance that has not started is kept and applied
 *                             once the instance starts, false by default.
 *                             {@link #withKeepEventsBeforeTheStart(boolean)} turns it on, and says when to and what it
 *                             costs
 * @param historyWithoutEffects whether the history a saga replays before it first goes live updates its state without
 *                             dispatching a command or arming a timer, false by default.
 *                             {@link #applyHistoryWithoutEffects()} turns it on, and says what a rebuild under it needs
 */
public record SagaRunnerConfig(Duration timerPollInterval, int timerBatchLimit, int maxCasAttempts,
                               RedeliveryDetection redeliveryDetection, Optional<Duration> quarantineAfter,
                               int reorderWindow, boolean keepEventsBeforeTheStart, boolean historyWithoutEffects) {

    /** How long one event keeps failing before {@link #defaults()} quarantines its instance. */
    public static final Duration DEFAULT_QUARANTINE_AFTER = Duration.ofMinutes(5);

    public SagaRunnerConfig {
        requireNonNull(timerPollInterval, "timerPollInterval cannot be null");
        requireNonNull(redeliveryDetection, "redeliveryDetection cannot be null");
        requireNonNull(quarantineAfter, "quarantineAfter cannot be null, use disableQuarantine() to never quarantine");
        if (quarantineAfter.filter(budget -> budget.isZero() || budget.isNegative()).isPresent()) {
            // Zero is refused because a reader can take it to mean "never" or "immediately". The Spring property
            // refuses it too.
            throw new IllegalArgumentException("quarantineAfter must be positive, use disableQuarantine() to never quarantine");
        }
        if (timerPollInterval.isZero() || timerPollInterval.isNegative()) {
            throw new IllegalArgumentException("timerPollInterval must be positive");
        }
        if (timerBatchLimit < 1) {
            throw new IllegalArgumentException("timerBatchLimit must be at least 1");
        }
        if (maxCasAttempts < 1) {
            throw new IllegalArgumentException("maxCasAttempts must be at least 1");
        }
        if (reorderWindow < 1) {
            throw new IllegalArgumentException("reorderWindow must be at least 1");
        }
    }

    /** A configuration that skips the events that reach an instance before its start event. */
    public SagaRunnerConfig(Duration timerPollInterval, int timerBatchLimit, int maxCasAttempts,
                            RedeliveryDetection redeliveryDetection, Optional<Duration> quarantineAfter, int reorderWindow) {
        this(timerPollInterval, timerBatchLimit, maxCasAttempts, redeliveryDetection, quarantineAfter, reorderWindow, false, false);
    }

    /** A configuration with the default reorder window. */
    public SagaRunnerConfig(Duration timerPollInterval, int timerBatchLimit, int maxCasAttempts,
                            RedeliveryDetection redeliveryDetection, Optional<Duration> quarantineAfter) {
        this(timerPollInterval, timerBatchLimit, maxCasAttempts, redeliveryDetection, quarantineAfter,
                SagaExecutionSupport.DEFAULT_REORDER_WINDOW);
    }

    /**
     * A configuration requiring redelivery detection, which is what every runner wants unless its feed is known to
     * carry no stream metadata at all.
     */
    public SagaRunnerConfig(Duration timerPollInterval, int timerBatchLimit, int maxCasAttempts) {
        this(timerPollInterval, timerBatchLimit, maxCasAttempts, RedeliveryDetection.REQUIRED);
    }

    /** A configuration that never quarantines. */
    public SagaRunnerConfig(Duration timerPollInterval, int timerBatchLimit, int maxCasAttempts,
                            RedeliveryDetection redeliveryDetection) {
        this(timerPollInterval, timerBatchLimit, maxCasAttempts, redeliveryDetection, Optional.empty());
    }

    /**
     * The default configuration: poll every 15 seconds, fire up to 100 due instances per poll, retry a lost save up to 50
     * times, require redelivery detection, and quarantine an instance whose event has kept failing for five minutes,
     * recording the inputs it skips meanwhile. The poll interval only bounds how late a due timer fires, and saga
     * timeouts run at a minutes-to-days timescale, so 15 seconds (the same default as JobRunr) keeps the store query
     * load low while firing well within tolerance. Lower it only when you rely on short timeouts firing promptly.
     */
    public static SagaRunnerConfig defaults() {
        return new SagaRunnerConfig(Duration.ofSeconds(15), 100, 50, RedeliveryDetection.REQUIRED, Optional.of(DEFAULT_QUARANTINE_AFTER),
                SagaExecutionSupport.DEFAULT_REORDER_WINDOW, false, false);
    }

    /** A copy of this configuration with a different poll interval. */
    public SagaRunnerConfig withTimerPollInterval(Duration interval) {
        return new SagaRunnerConfig(interval, timerBatchLimit, maxCasAttempts, redeliveryDetection, quarantineAfter, reorderWindow, keepEventsBeforeTheStart,
                historyWithoutEffects);
    }

    /** A copy of this configuration with a different redelivery-detection posture. */
    public SagaRunnerConfig withRedeliveryDetection(RedeliveryDetection detection) {
        return new SagaRunnerConfig(timerPollInterval, timerBatchLimit, maxCasAttempts, detection, quarantineAfter, reorderWindow, keepEventsBeforeTheStart,
                historyWithoutEffects);
    }

    /**
     * A copy of this configuration that quarantines an instance once it has kept failing for {@code quarantineAfter}.
     * {@link #defaults()} quarantines after five minutes. It applies on every subscription model. A runner with a state
     * store that does not implement {@link org.occurrent.dsl.saga.SagaStateStoreSkippedInputs} refuses to start while
     * quarantine is on, see {@link SagaRunner}.
     * <p>
     * Five minutes is a reasonable budget. Once a MongoDB subscription model's backoff saturates it retries every two
     * seconds, so five minutes is about a hundred and fifty attempts. A replica-set election takes seconds and a
     * rolling restart a minute or two, so both finish well inside it without quarantining anything.
     * <p>
     * The budget runs from the first time an event failed, not from its latest failure. So an event whose earlier
     * failure the instance still records, from longer ago than the budget, quarantines the instance the first time it
     * fails again. Replaying a parked event, turning quarantine on for an event that failed while it was off, and
     * moving a MongoDB subscription back by hand to before a failed event all produce such an event.
     * <p>
     * A quarantined instance records the events of the inputs it skips, and of the input it stopped on.
     * {@link SagaSubscription#release(String)} brings it back by replaying those events, the one it stopped on first.
     * Deleting a quarantined instance deletes the only copy the saga keeps of the events it skipped. A timer that came
     * due meanwhile fires after all of them, so a recorded input from after a deadline can cancel or re-arm the timer
     * before it fires. "A quarantined saga instance can be released, and quarantine is on by default" in the 0.35.0
     * upgrade guide says more.
     * <p>
     * Use {@link #disableQuarantine()} to turn quarantine off.
     *
     * @throws NullPointerException     if {@code quarantineAfter} is {@code null}
     * @throws IllegalArgumentException if {@code quarantineAfter} is zero or negative
     */
    public SagaRunnerConfig withQuarantineAfter(Duration quarantineAfter) {
        requireNonNull(quarantineAfter, "quarantineAfter cannot be null, use disableQuarantine() to never quarantine");
        return new SagaRunnerConfig(timerPollInterval, timerBatchLimit, maxCasAttempts, redeliveryDetection, Optional.of(quarantineAfter), reorderWindow, keepEventsBeforeTheStart,
                historyWithoutEffects);
    }

    /**
     * A copy of this configuration that never quarantines. A faulty
     * instance then keeps failing for as long as the subscription model offers the failed event again, which is the
     * behaviour every version up to 0.33.0 had.
     * <p>
     * What the failing event holds up meanwhile is decided by whatever feeds the subscription, and
     * {@link org.occurrent.dsl.saga.SagaStatus#QUARANTINED} says what that can be.
     */
    public SagaRunnerConfig disableQuarantine() {
        return new SagaRunnerConfig(timerPollInterval, timerBatchLimit, maxCasAttempts, redeliveryDetection, Optional.empty(), reorderWindow, keepEventsBeforeTheStart,
                historyWithoutEffects);
    }

    /**
     * A copy of this configuration that keeps, or doesn't keep, an event that reaches an instance before its start
     * event. Off by default, and such an event is then acknowledged and skipped for good, as in 0.34.0. With
     * {@code true} the event is stored with the instance and applied right after the start event.
     * <p>
     * Turn it on when
     * <ul>
     *   <li>the feed can deliver events out of order, such as a Kafka topic with several partitions, several RabbitMQ
     *       consumers on a queue, or a source that parks a start event that keeps failing and goes on with the next
     *       event</li>
     *   <li>an event of another stream can come before the start event and has to count. A payment in a stream of its
     *       own can be written before the order that starts the instance.</li>
     * </ul>
     * Leave it off when the saga handles events that often belong to no instance. With it on, each of those stores an
     * instance that has not started and a copy of the event, and nothing removes them until the start event comes or you
     * delete the instance with {@code SagaStateStore.delete(sagaId)}. {@code SagaInstances} lists such an instance as
     * {@code ACTIVE}. An event of another stream is applied after the start however old it is, since its order against
     * the start event isn't known. An event of the start event's own stream that is older than the start event is never
     * applied. It is removed once the instance starts, and a WARN names it.
     * <p>
     * That is also what happens when the source parks one start event and a later start event of the same stream starts
     * the instance. The events kept between the two are older than the start event that applied, so they are removed
     * and not applied.
     * <p>
     * Keeping such an event writes it and the instance in one atomic write. A store that cannot write atomically, such
     * as MongoDB on a standalone server, makes a runner that keeps them refuse to start, with quarantine on or off. Run
     * MongoDB as a replica set, which can have a single member.
     * <p>
     * When you turn it off again, an instance that holds events still applies them after its start event. An instance
     * that is quarantined before it has started records each event that reaches it, with this on or off, and a release
     * applies them after the start event in the order they arrived.
     */
    public SagaRunnerConfig withKeepEventsBeforeTheStart(boolean keepEventsBeforeTheStart) {
        return new SagaRunnerConfig(timerPollInterval, timerBatchLimit, maxCasAttempts, redeliveryDetection, quarantineAfter, reorderWindow, keepEventsBeforeTheStart,
                historyWithoutEffects);
    }

    /**
     * A copy of this configuration where the history a saga replays before it first goes live updates the state of
     * each instance and dispatches no command and arms no timer for it. Off by default, and then a replay dispatches the
     * commands of every event it delivers, as in 0.34.0.
     * <p>
     * It's for a rebuild under a new subscription id, which replays the whole history into a new store. The saga goes
     * live as soon as that first catch-up has read the history, and every event after that runs {@code onStart} and the
     * reactions as before, whatever extensions it has. The state store records when that happened, so a restart
     * before it goes on applying the history without effects, and a restart after it reacts to the events it hasn't
     * applied, even when no live event arrived before the restart. This needs a state store that implements
     * {@link org.occurrent.dsl.saga.SagaStateStoreActivations} and a subscription model that tells the saga when its
     * catch-ups begin and end through
     * {@link org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions#listenForCatchup}, as
     * {@code CatchupThenPushSubscriptionModel}, {@code StreamCatchupSubscriptionModel}, {@code DcbCatchupSubscriptionModel}
     * and {@code CatchupSubscriptionModel} do, and without them every event is live.
     * <p>
     * A saga paused in the middle of that history and resumed at {@code StartAt.now()} is live from the resume, and every
     * event it receives after that runs with its effects. The resume skips the rest of the
     * history, and a start from the stored position doesn't read it either. A later start from the beginning reads it
     * again, and then applies each event the saga hasn't applied yet with its effects.
     * <p>
     * A rebuild under it needs every writer of the events the saga handles stopped from when the old id stops until
     * {@link SagaSubscription#isLive()} returns {@code true} for the new id. An event written in between can be read
     * by the new id's replay, so it updates the state and gets no reaction from either id, and the commands it should
     * have caused are never dispatched.
     * <p>
     * The state store records that the saga is live a moment after the history read ends, on the saga's timer thread,
     * and {@code isLive()} returns {@code true} once it has. On every other node that runs the saga it
     * returns {@code true} within one {@code timerPollInterval} after that, since each node asks the state store on
     * every poll until the saga is live. If the process crashes before the store has recorded it, or closing the saga
     * gives up after 10 seconds on a store that refuses the write, the store still says the saga is replaying. The
     * restarted saga then applies its catch-up without effects again and logs a WARN, so the writers stay stopped
     * until the restarted saga's {@code isLive()} returns {@code true}.
     */
    public SagaRunnerConfig applyHistoryWithoutEffects() {
        return new SagaRunnerConfig(timerPollInterval, timerBatchLimit, maxCasAttempts, redeliveryDetection, quarantineAfter, reorderWindow, keepEventsBeforeTheStart,
                true);
    }

    /**
     * A copy of this configuration with a different reorder window, see {@code reorderWindow} on this record.
     *
     * @throws IllegalArgumentException if {@code reorderWindow} is less than 1
     */
    public SagaRunnerConfig withReorderWindow(int reorderWindow) {
        return new SagaRunnerConfig(timerPollInterval, timerBatchLimit, maxCasAttempts, redeliveryDetection, quarantineAfter, reorderWindow, keepEventsBeforeTheStart,
                historyWithoutEffects);
    }
}

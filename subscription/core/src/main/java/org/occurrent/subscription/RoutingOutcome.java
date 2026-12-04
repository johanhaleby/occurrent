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

package org.occurrent.subscription;

/**
 * What a single routing evaluation decided for one event, on the blocking and reactor {@code RegisteringSubscribable}
 * and everything built on it ({@code PushObserver}, and {@code DomainEventFeed}'s live match).
 * <p>
 * A caller that acknowledges an externally sourced event (a broker message, say) reads {@link #disposition()}
 * rather than testing the six constants itself. That answer is one of four {@link Disposition} values, and it is
 * what decides whether the event is acknowledged, held for later, sent through the caller's own failure policy, or
 * stopped on. {@link #mayAcknowledge()} answers the one question a broker source asks most.
 * <p>
 * {@link #DELIVERED} and {@link #FILTERED} describe an event a filter evaluated and either accepted or declined on
 * its own terms, which is why those two share a disposition. The other four each say something different about why
 * the event was not consumed, and each calls for a different response.
 * <ul>
 *   <li>{@link #DEFERRED} and {@link #UNAVAILABLE} mean nothing is wrong. Offer the event again later.</li>
 *   <li>{@link #NOT_DELIVERABLE} means the filter failed to answer, or a registered action refused the event
 *       without promising the refusal is permanent. The caller's own failure policy decides.</li>
 *   <li>{@link #REFUSED} means a registered action refused the event and promised that refusing is permanent for
 *       it. Offering the same event to the same registration again gets the same answer, so stop instead.</li>
 * </ul>
 * <p>
 * Two of the six always come with an exception propagating to the caller as well, {@link #NOT_DELIVERABLE} and
 * {@link #REFUSED}, with one exception. A push model's {@code acceptOrDefer(..)} returns a refusal as its
 * outcome without throwing, so only a filter's own failure propagates from it. {@link #DELIVERED} may come with an
 * exception, since a handler that ran and threw is still a handler that ran, and its exception propagates after this
 * outcome has been reported. {@link #FILTERED}, {@link #DEFERRED} and {@link #UNAVAILABLE} never do.
 * <p>
 * So outside {@code acceptOrDefer(..)}, an outcome that arrives on its own, with nothing thrown, is one of
 * those three, and a caller can tell an event
 * nothing was able to receive from an event something tried to receive and failed on without reading any state a
 * concurrent lifecycle call could have changed in the meantime.
 * <p>
 * All six come out of one evaluation, not a check taken before or after dispatch. A check taken separately would
 * let a {@code stop()}, a {@code pauseSubscription} or a {@code cancelSubscription} land between the check and the
 * dispatch, so the outcome reported here is guaranteed to be the one that was true at the moment routing decided it,
 * not at some other moment a race could have moved past it.
 */
public enum RoutingOutcome {

    /**
     * A running, unpaused subscription's filter accepted the event, and it genuinely landed. It may be buffered
     * where a handler will eventually run against it, delivered immediately, or already applied by an earlier
     * attempt. A direct dispatch such as the blocking or reactor {@code PushObserver} reports this outcome only
     * once the registered handler has run (or, on the reactor stack, once its {@code Mono} has completed or
     * errored), whether it succeeded or failed, never before. Whether the handler succeeds or fails is a separate
     * signal from this outcome either way. Consult the reporting method's own javadoc for what this outcome
     * guarantees on a particular surface.
     */
    DELIVERED,

    /**
     * The subscription evaluated the event under the filter registered at that moment and declined it. Redelivering
     * the same event against that same registration would loop forever, since the filter's answer for a fixed
     * registration does not depend on how many times the event is offered to it. A later redelivery is only safe to
     * skip if the registration in force has not changed since this outcome was reported.
     */
    FILTERED,

    /**
     * The filter was asked and threw instead of answering, so it neither accepted nor declined the event. The
     * exception it threw propagates to the caller as well, which is why a filter failure never arrives quietly. What to
     * do next is the caller's own failure policy to decide, since a filter that fails on one event may answer the
     * next one, and a filter that fails on every event needs an operator rather than a redelivery.
     * <p>
     * Also reported for a registered action that refused the event before attempting dispatch without promising the
     * refusal is permanent, a reactor catch-up-then-live engine whose live buffer is full while its replay is still
     * running, say. That refusal clears on its own once the replay drains, so it is a failure to report rather than
     * a reason to stop. A refusal the action does promise is permanent reports {@link #REFUSED} instead, as a blocking
     * catch-up-then-live engine does for a full live buffer, since its catch-up then fails. A push
     * model's {@code acceptOrDefer(..)} returns this refusal without throwing its cause.
     * <p>
     * On the reactor stack a catch-up-then-live engine also reports this outcome after its handler has run, when it
     * refused an event that handler fed back into the same engine while handling the reported event. A blocking one
     * reports it when its handler threw a {@link RuntimeException} after the catch-up had failed for good, and the
     * subscription was cancelled or the model shut down while the handler ran.
     */
    NOT_DELIVERABLE,

    /**
     * The event reached a registration whose target cannot accept it yet, a catch-up-then-live engine still
     * replaying, say. Never a stand-in for {@link #NOT_DELIVERABLE} or {@link #REFUSED}. Nothing here is broken,
     * wrong, or permanently undeliverable, so a caller must redeliver rather than park or discard. A caller may retry
     * arbitrarily many times, though a target that is stopped rather than merely replaying needs an operator to
     * restart it, redelivery alone will not resolve that case. Each attempt is evaluated fresh.
     * <p>
     * On the reactor stack a catch-up-then-live engine also reports this outcome after its handler has run, when a
     * replay holds back an event that handler fed back into the same engine while handling the reported event.
     * <p>
     * The handler may already have run for a deferred event, and it can run again when the event is offered again, so
     * a handler with side effects has to tolerate that. Which offers the target skips, and for how long, is the
     * target's to say, so read the javadoc of the model or feed that reported this outcome.
     */
    DEFERRED,

    /**
     * No registration was in a position to be asked. Nothing is registered, the model is not running, or the sole
     * subscription is paused, so no filter and no handler ran and nothing was thrown.
     * <p>
     * Every one of those three can change without anyone touching the event, so a caller offers it again later
     * rather than sending it through a failure policy. A stopped model or a paused subscription still needs an
     * operator to start or resume it before an offer succeeds, so a caller that only redelivers will keep getting
     * this same answer until that happens.
     */
    UNAVAILABLE,

    /**
     * A registered action refused the event before attempting any dispatch, and promised that refusing is permanent
     * for that registration. A catch-up-then-live engine whose replay has failed is the case this exists for. The
     * refusal's own cause propagates to the caller as well, except from a push model's {@code acceptOrDefer(..)},
     * which returns this outcome without throwing.
     * <p>
     * Offering the same event to the same registration again gets the same answer, so a caller stops rather than
     * parking, discarding or redelivering. Recovery is a lifecycle action, cancelling the subscription and
     * subscribing again, or building a new projection feed. With more than one instance running it, recovery stops
     * every instance instead, deletes the catch-up marker the checkpoint storage keeps under its id, if it keeps one,
     * starts one instance again with the same start, and starts the others once it has stored the marker, as
     * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the upgrade guide</a>
     * describes. On the reactor stack the refusal can also come from a catch-up that found a checkpoint under the id
     * that is not a catch-up marker, such as a durable subscription's, and the error the catch-up logs says so. A
     * cancel deletes that checkpoint too, so cancel or delete it only when nothing else uses it, and otherwise replace
     * the subscription with one under a new id. Under a new id the subscription starts from the beginning of the
     * history and repeats everything its handler does, the records it writes, the commands it dispatches and the
     * messages it sends. Stop every instance on the old id before the first one on the new id starts. Stopping them
     * doesn't prevent the repeats. With more than one instance, what else a new id needs depends on where each
     * instance keeps what it builds and which broker queue or consumer group it consumes, as
     * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the
     * upgrade guide</a> describes. A refusal that can clear on its own reports
     * {@link #NOT_DELIVERABLE} instead, so this outcome alone is enough to decide on.
     * <p>
     * On the reactor stack a catch-up-then-live engine also reports this outcome after its handler has run, when it
     * refused an event that handler fed back into the same engine while handling the reported event, and its refusal
     * is permanent. A blocking one reports it when its handler threw a {@link RuntimeException} after the catch-up
     * had failed for good, unless the subscription was cancelled or the model shut down while the handler ran.
     */
    REFUSED;

    /**
     * What a caller that owns the event does with it now. Four answers over these six outcomes, so a broker
     * source decides on this rather than on the constants themselves.
     *
     * @return the disposition this outcome calls for
     */
    public Disposition disposition() {
        return switch (this) {
            case DELIVERED, FILTERED -> Disposition.ACKNOWLEDGE;
            case DEFERRED, UNAVAILABLE -> Disposition.HOLD;
            case NOT_DELIVERABLE -> Disposition.FAIL;
            case REFUSED -> Disposition.STOP;
        };
    }

    /**
     * Whether this outcome lets a caller acknowledge the event to whatever handed it over. True for
     * {@link #DELIVERED} and {@link #FILTERED}, false for the other four.
     *
     * @return true when {@link #disposition()} is {@link Disposition#ACKNOWLEDGE}
     */
    public boolean mayAcknowledge() {
        return disposition() == Disposition.ACKNOWLEDGE;
    }

    /**
     * What a caller does with an event once {@link #disposition()} has read its outcome. Four values rather than
     * six, because a caller responds the same way to {@link #DELIVERED} and {@link #FILTERED}, and the same way
     * again to {@link #DEFERRED} and {@link #UNAVAILABLE}.
     */
    public enum Disposition {

        /**
         * Acknowledge the event to whatever handed it over, and expect no redelivery of it.
         */
        ACKNOWLEDGE,

        /**
         * Hold the event unacknowledged and offer it again later. Nothing about it is broken, so this bypasses
         * the caller's own failure policy, including any parking that policy does.
         * <p>
         * For a broker message, holding it unacknowledged does not bring it back on its own. The message has to reach
         * the listener again, and nothing may acknowledge or commit past it until it has been applied. On RabbitMQ
         * that means {@code basicNack} or {@code basicReject} with requeue, or closing the channel. A delivery that is
         * only left unacknowledged stays outstanding while the channel is open and counts against the prefetch, so the
         * consumer can stop receiving messages. On Kafka a committed offset covers every earlier record in its
         * partition, so auto-commit has to be off, and no later record in that partition may be processed or
         * committed before the consumer seeks back to this record and polls again from there.
         * {@code RabbitMqDomainEventSource}, {@code RabbitMqCloudEventSource}, {@code KafkaDomainEventSource} and
         * {@code KafkaCloudEventSource} already do this.
         */
        HOLD,

        /**
         * Let the caller's own failure policy decide, which is what a redelivery limit and a parking destination
         * are for.
         */
        FAIL,

        /**
         * Stop consuming for good. Offering the event again gets the same answer, so recovery is a lifecycle
         * action rather than a redelivery.
         */
        STOP
    }
}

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

package org.occurrent.subscription.push.reactor;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.occurrent.subscription.RoutingOutcome;

/**
 * The reactive counterpart of the blocking {@code PushObserver}. It is told about each event
 * {@link PushSubscriptionModel#accept(CloudEvent)} is asked to deliver, once the matched registration's action has
 * run (or the model found no running, unpaused registration for it at all), so a misconfigured queue binding, a
 * missing declared event type or a type-mapping typo can be told apart from a saga or projection that received an
 * event and chose not to act on it. {@code accept(...)} itself stays silent about all of these by design, see ADR
 * 104. A filter or an action that fails in a way this model does not catch skips this call entirely, and the
 * paragraph below names those failures. The action is what the model registers for a subscription, and the handler
 * is the function a caller passes to {@code subscribe(..)}, which the action hands the event to.
 * <p>
 * The filter is run inside a catch of {@link RuntimeException} and {@link AssertionError}, and an action's failure
 * is caught whatever it is, apart from an {@link Error} other than an {@link AssertionError}. An undeclared checked
 * exception or such an {@link Error} from the filter, and such an {@link Error} from the action, propagate with the
 * observer never told. Every other event reaches this call once, whether or not a handler ends up running.
 * {@code outcome} is {@link RoutingOutcome#DELIVERED}
 * only when the model is running, a currently registered, unpaused subscription's filter accepted the event, and
 * the action ran and neither refused the event before attempting it nor declined it by completing with
 * {@code false}, independent of whether that handler then completes or errors, apart from the {@link Error} named
 * above, which reports nothing at all. An action that declined the event that way reports
 * {@link RoutingOutcome#DEFERRED} instead. Have the broker deliver that event again, and know the handler may already
 * have run for it, so a handler with side effects has to tolerate running more than once for the same event. A
 * {@link CatchupThenPushSubscriptionModel} in front declines an event it refuses rather than buffers while it
 * replays, and the handler has not run for it then. It also declines an event after the handler has run for it,
 * when a replay holds back what the handler wrote while handling that event. Once what the handler wrote is
 * applied, that model adds the event's id and source to an in-memory set it keeps for that handover, and skips an
 * offer whose id and source are in the set. The set holds the last {@code dedupCacheSize} entries added and drops
 * the oldest first, so an offer after that many later events were added, after a restart, or to a new handover
 * runs the handler again.
 * With a
 * {@link CatchupThenPushSubscriptionModel} in front, an event written from inside its handler is reported
 * {@link RoutingOutcome#DELIVERED} once it is queued, before the handler has run for it. It is queued behind that
 * handler. When a replayed event's handler wrote it, it is applied after the rest of the replayed events and before
 * the catch-up writes its marker. When that model refuses an event the handler wrote,
 * the event the handler was running for is reported {@link RoutingOutcome#NOT_DELIVERABLE} or
 * {@link RoutingOutcome#REFUSED}, although its action ran.
 * It is {@link RoutingOutcome#FILTERED} when that
 * same subscription evaluated the event and declined it, and {@link RoutingOutcome#UNAVAILABLE} when there was
 * no running, unpaused subscription for the event to reach at all, whether because nothing is registered, the model
 * is stopped, or the subscription is paused.
 * <p>
 * A broker listener acknowledges on the outcome the {@link reactor.core.publisher.Mono} from
 * {@link PushSubscriptionModel#acceptOrDefer(CloudEvent)} completes with, never on what this observer is told
 * for {@code accept(...)}, which reports {@link RoutingOutcome#DELIVERED} for an action that errored too.
 * {@link RoutingOutcome}'s values are kept apart rather than collapsed back into a single flag. Read that enum for
 * what each of them asks a caller to do next, since offering the event again, applying a failure policy and
 * stopping for good are three different answers. The outcome shares the same
 * filter evaluation the decision to call the
 * action is made from, so the two can never disagree, and no lifecycle transition landing between the evaluation
 * and this call can change which outcome is reported.
 * <p>
 * A filter that throws while being evaluated (a supplied {@code DataFieldReader} can) never gets to answer whether
 * it matched. A {@link RuntimeException} or {@link AssertionError} is reported to the observer as
 * {@link RoutingOutcome#NOT_DELIVERABLE} instead, standing in for the answer that never came, never as
 * {@link RoutingOutcome#FILTERED}, since a filter that failed to answer did not decline the event. That error still
 * propagates after the observer has been told. Any other failure, an undeclared checked exception or an
 * {@link Error} other than an {@link AssertionError}, skips the observer entirely and propagates straight out.
 * <p>
 * Whatever it is being told, any {@link Exception} the observer throws, a checked one included, is caught and
 * logged rather than propagated, and so is an {@link AssertionError}, so a broken observer cannot turn an event
 * that was actually delivered into a broker redelivery, and cannot stop the events after it in the same batch
 * from being routed.
 * <p>
 * An {@link InterruptedException} is caught like any other, and the interrupt flag is set again on whichever
 * thread ran the observer. Which thread that is depends on what the report was decided from. The ones decided
 * without calling the action, {@link RoutingOutcome#UNAVAILABLE}, {@link RoutingOutcome#FILTERED} and a filter
 * failure's {@link RoutingOutcome#NOT_DELIVERABLE}, run on the thread that subscribed. So do the ones decided from
 * an action that threw instead of returning a {@link reactor.core.publisher.Mono}, whether it threw a refusal or
 * any other exception, since the error is raised as the model's {@code Mono} is subscribed to. The ones decided
 * from the {@code Mono} the action returned, {@link RoutingOutcome#DELIVERED}, {@link RoutingOutcome#DEFERRED} and a
 * refusal's own outcome, run on whichever thread that {@code Mono} signalled on. In a batch, the subscription for
 * one event happens on the thread the event before it finished on.
 * <p>
 * A pooled worker clears a stray flag before its next task, so the caller may never see an interrupt the observer
 * raised. An observer that needs one to reach the caller has to record it itself.
 * <p>
 * Any other {@link Error} the observer throws is not caught. Where it goes next depends on whether the model
 * already had a failure of its own to propagate, not on which outcome the observer was told. Reported alongside
 * such a failure, whether it came from the filter, the action or a refusal {@code accept(...)} errors with, the observer's
 * {@link Error} is attached to it through {@link Throwable#addSuppressed(Throwable)} and that failure is what
 * propagates, so a failure is never replaced by a failure in reporting it. Reported with nothing else in flight,
 * it propagates on its own. {@link RoutingOutcome#DELIVERED} reaches the observer both ways, since an action that
 * errored is reported delivered too.
 * <p>
 * The returned {@link reactor.core.publisher.Mono} from {@link PushSubscriptionModel#accept(CloudEvent)} is cold, so
 * "once per event" means once per subscription to it, not once per event handed to {@code accept(..)}. Subscribing
 * twice to the same {@code Mono} observes the event twice and, if eligible, calls its action twice, the same way
 * {@code route(CloudEvent)} calls it again on a resubscription.
 * <p>
 * The default, {@link #noop()}, changes nothing for existing code, and {@link PushSubscriptionModel} skips both this
 * call and the match check entirely when no other observer is configured.
 */
@NullMarked
@FunctionalInterface
public interface PushObserver {

    /**
     * @param cloudEvent The event {@code accept(...)} was asked to deliver.
     * @param outcome    What the single routing evaluation for this event decided.
     */
    void observe(CloudEvent cloudEvent, RoutingOutcome outcome);

    /**
     * An observer that does nothing, the default every {@link PushSubscriptionModel} constructor uses when none is
     * given. Always the same instance, which is what lets {@link PushSubscriptionModel} tell "nobody is observing"
     * from "an observer that happens to do nothing" and skip the match check for the former.
     */
    static PushObserver noop() {
        return PushObserverNoop.INSTANCE;
    }
}

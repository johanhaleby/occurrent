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

package org.occurrent.subscription.push.blocking;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.occurrent.subscription.RoutingOutcome;

/**
 * Told about each event {@link PushSubscriptionModel#accept(CloudEvent)} is asked to deliver, once the matched
 * registration's action has run (or the model found no running, unpaused registration for it at all), so a
 * misconfigured queue binding, a missing declared event type or a type-mapping typo can be told apart from a saga
 * or projection that received an event and chose not to act on it. {@code accept(...)} itself stays silent about
 * all of these by design, see ADR 104. A filter or an action that fails in a way this model does not catch skips
 * this call entirely, and the paragraph below names those failures.
 * <p>
 * The filter is run inside a catch of {@link RuntimeException} and {@link AssertionError}, so an undeclared checked
 * exception or an {@link Error} other than an {@link AssertionError} from it propagates with the observer never told.
 * The action is run inside a catch of {@link Exception} and {@link AssertionError}, so only an {@link Error} other than
 * an {@link AssertionError} from it does. Every other event reaches this call once, whether or not a handler ends
 * up running. {@code outcome} is {@link RoutingOutcome#DELIVERED}
 * only when the model is running, a currently registered, unpaused subscription's filter accepted the event, and
 * the registration's action ran and neither refused the event before attempting it nor declined it by returning
 * {@code false}, independent of whether that action then succeeds or throws an exception, an undeclared checked one
 * included, or an {@link AssertionError}. An action that declined the event that way reports {@link RoutingOutcome#DEFERRED}
 * instead, which the paragraph on {@code acceptOrDefer(...)} below describes. Behind a
 * {@link CatchupThenPushSubscriptionModel} whose catch-up has failed for good, the outcome for a handler that throws
 * a {@link RuntimeException} is {@link RoutingOutcome#REFUSED} instead, or {@link RoutingOutcome#NOT_DELIVERABLE}
 * when the subscription was cancelled or the model shut down while the handler ran. It is
 * {@link RoutingOutcome#FILTERED} when that same subscription evaluated the event and declined it, and
 * {@link RoutingOutcome#UNAVAILABLE} when there was no running, unpaused subscription for the event to reach at
 * all, whether because nothing is registered, the model is stopped, or the subscription is paused.
 * <p>
 * A broker listener acknowledges on the outcome {@link PushSubscriptionModel#acceptOrDefer(CloudEvent)}
 * returns, never on what this observer is told for {@code accept(...)}. Behind a
 * {@link CatchupThenPushSubscriptionModel}, {@code accept(...)} reports {@link RoutingOutcome#DELIVERED} for an
 * event that model has only buffered, and an action that threw is reported {@link RoutingOutcome#DELIVERED} too,
 * unless it threw a {@link RuntimeException} after the catch-up had failed for good.
 * {@link RoutingOutcome}'s values are kept apart rather than collapsed back into a single flag. Read that enum for
 * what each of them asks a caller to do next, since offering the event again, applying a failure policy and
 * stopping for good are three different answers. The outcome shares the same filter evaluation the decision to
 * call the action is made from, so the two can never disagree, and no lifecycle transition landing between the
 * evaluation and this call can change which outcome is reported.
 * <p>
 * <strong>A broker source feeding this model from outside the process, rather than the in-memory event store's
 * write path that {@code accept(..)} serves, should call
 * {@link PushSubscriptionModel#acceptOrDefer(CloudEvent)} instead.</strong> When this model is wrapped in a
 * {@link CatchupThenPushSubscriptionModel} that has not reached live yet,
 * {@code acceptOrDefer(...)} refuses such an event outright rather than buffering it, reported
 * {@link RoutingOutcome#DEFERRED}, safe to redeliver and never a reason to acknowledge. It also returns the outcome
 * it reports here, so a broker listener needs no observer to decide. {@code RabbitMqCloudEventSource}
 * and {@code KafkaCloudEventSource} do exactly this, and are correct with no further configuration:
 * {@link CatchupThenPushSubscriptionModel#isReadyForLiveDelivery(String)} and their own {@code readinessSource}
 * remain available, but only as an optional pacing hint that cuts down on how often that refuse-and-redeliver round
 * trip happens, not as a correctness requirement.
 * <p>
 * A filter that throws while being evaluated (a supplied {@code DataFieldReader} can) never gets to answer whether
 * it matched. A {@link RuntimeException} or {@link AssertionError} is reported to the observer as
 * {@link RoutingOutcome#NOT_DELIVERABLE} instead, standing in for the answer that never came, never as
 * {@link RoutingOutcome#FILTERED}, since a filter that failed to answer did not decline the event. That exception
 * still propagates after the observer has been told. Any other failure, an undeclared checked exception or an
 * {@link Error} other than an {@link AssertionError}, skips the observer entirely and propagates straight out.
 * <p>
 * Whatever it is being told, any {@link Exception} the observer throws, a checked one included, is caught and
 * logged rather than propagated, and so is an {@link AssertionError}, so a broken observer cannot turn an event
 * that was actually delivered into a broker redelivery, and cannot stop the events after it in the same batch
 * from being routed. An {@link InterruptedException} is caught like any other, and the calling thread is left
 * interrupted so the caller can act on it.
 * <p>
 * Any other {@link Error} the observer throws is not caught. Where it goes next depends on whether the model
 * already had a failure of its own to propagate, not on which outcome the observer was told. Reported alongside
 * such a failure, whether it came from the filter, the action or a refusal {@code accept(...)} throws, the observer's
 * {@link Error} is attached to it through {@link Throwable#addSuppressed(Throwable)} and that failure is what
 * propagates, so a failure is never replaced by a failure in reporting it. Reported with nothing else in flight,
 * it propagates on its own. {@link RoutingOutcome#DELIVERED} reaches the observer both ways, since an action that
 * threw is reported delivered too.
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

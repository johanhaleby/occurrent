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
import io.cloudevents.CloudEventData;
import io.cloudevents.SpecVersion;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover.PreDispatchRefusalException;
import org.occurrent.subscription.internal.HandoverMessages;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * When the handler of an event feeds a second event back into the same catch-up, and the catch-up refuses that second
 * event, the handler ran. The refusal is then that handler's failure and the first event is reported DELIVERED. Only a
 * call the catch-up refuses before its handler runs is reported as a refusal, unless the catch-up has failed for good,
 * which acceptOrDefer reports as REFUSED also when the handler threw something else. That REFUSED stops a source, so it
 * is reported as NOT_DELIVERABLE instead once the subscription was cancelled, or the model shut down, while the handler
 * ran. A handler of a healthy catch-up that throws its own exception is DELIVERED and its exception is rethrown, also
 * after a cancel or a shutdown.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushSubscriptionModelReentrantRefusalTest {

    private final List<Observed> observed = new CopyOnWriteArrayList<>();
    private final PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing(),
            (CloudEvent ce, RoutingOutcome outcome) -> observed.add(new Observed(ce, outcome)));

    {
        liveFeed.liveFeedReady();
    }

    private record Observed(CloudEvent event, RoutingOutcome outcome) {
    }

    @Test
    void a_handler_whose_reentrant_accept_is_refused_reports_delivered_and_rethrows_that_refusal_from_accept() throws Exception {
        CloudEvent e = event("1");
        CloudEvent f = eventWithoutId();
        AtomicReference<Throwable> escaped = new AtomicReference<>();
        subscribeLive(ce -> feedBack(f, escaped));

        Throwable thrown = catchThrowable(() -> liveFeed.accept(e));

        assertThat(escaped.get()).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(thrown).isSameAs(escaped.get());
        assertThat(outcomeOf(e)).containsExactly(RoutingOutcome.DELIVERED);
        assertThat(outcomeOf(f)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    @Test
    void a_handler_whose_reentrant_accept_is_refused_reports_delivered_and_rethrows_that_refusal_from_accept_or_defer() throws Exception {
        CloudEvent e = event("1");
        CloudEvent f = eventWithoutId();
        AtomicReference<Throwable> escaped = new AtomicReference<>();
        subscribeLive(ce -> feedBack(f, escaped));

        Throwable thrown = catchThrowable(() -> liveFeed.acceptOrDefer(e));

        assertThat(escaped.get()).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(thrown).isSameAs(escaped.get());
        assertThat(outcomeOf(e)).containsExactly(RoutingOutcome.DELIVERED);
        assertThat(outcomeOf(f)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    @Test
    void a_call_the_handover_refuses_itself_reports_a_refusal_from_accept_without_running_the_handler() throws Exception {
        CloudEvent withoutId = eventWithoutId();
        AtomicInteger handlerCalls = new AtomicInteger();
        subscribeLive(ce -> handlerCalls.incrementAndGet());

        Throwable thrown = catchThrowable(() -> liveFeed.accept(withoutId));

        assertThat(thrown).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(handlerCalls).hasValue(0);
        assertThat(outcomeOf(withoutId)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    @Test
    void a_call_the_handover_refuses_itself_reports_a_refusal_from_accept_or_defer_without_running_the_handler() throws Exception {
        CloudEvent withoutId = eventWithoutId();
        AtomicInteger handlerCalls = new AtomicInteger();
        subscribeLive(ce -> handlerCalls.incrementAndGet());

        RoutingOutcome outcome = liveFeed.acceptOrDefer(withoutId);

        assertThat(outcome).isEqualTo(RoutingOutcome.NOT_DELIVERABLE);
        assertThat(handlerCalls).hasValue(0);
        assertThat(outcomeOf(withoutId)).containsExactly(outcome);
    }

    // The key is taken as the event arrives, so an event without an id is refused to its caller rather than buffered
    // for the drain, where its key would fail the catch-up for good and every event after it would be REFUSED
    @Test
    void an_event_without_an_id_during_the_catch_up_is_not_deliverable_and_the_catch_up_delivers_the_next_event_and_goes_live() {
        InMemoryEventStore store = new InMemoryEventStore();
        store.write("s1", List.of(event("1")));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, liveFeed, null);
        CountDownLatch replaying = new CountDownLatch(1);
        CountDownLatch replayMayGoOn = new CountDownLatch(1);
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            if (ce.getId().equals("1")) {
                replaying.countDown();
                await(replayMayGoOn);
            }
            handled.add(ce.getId());
        });
        await(replaying);
        CloudEvent withoutId = eventWithoutId();
        CloudEvent buffered = event("2");

        Throwable thrown = catchThrowable(() -> liveFeed.accept(withoutId));
        liveFeed.accept(buffered);
        replayMayGoOn.countDown();
        // Bounded only, so a catch-up that never goes live is caught by the outcome below
        eventually(() -> model.isReadyForLiveDelivery("sub"));
        RoutingOutcome afterTheCatchUp = liveFeed.acceptOrDefer(event("3"));

        assertThat(thrown).isInstanceOf(PreDispatchRefusalException.class).hasMessage(HandoverMessages.dedupKeyRequired());
        assertThat(outcomeOf(withoutId)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
        assertThat(afterTheCatchUp).isEqualTo(RoutingOutcome.DELIVERED);
        assertThat(handled).containsExactly("1", "2", "3");
    }

    @Test
    void a_catch_up_listener_whose_reentrant_accept_is_refused_reports_the_replayed_event_delivered_and_rethrows_that_refusal() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEvent replayed = event("1");
        store.write("s1", List.of(replayed));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, liveFeed, null);
        CloudEvent f = eventWithoutId();
        AtomicReference<Throwable> escaped = new AtomicReference<>();
        AtomicInteger handlerCalls = new AtomicInteger();
        model.listenForCatchup("sub", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
            }

            @Override
            public void historyRead(Object episode) {
            }

            @Override
            public void alreadyDeliveredByReplay(CloudEvent event) {
                feedBack(f, escaped);
            }
        });
        assertThat(model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> handlerCalls.incrementAndGet())
                .waitUntilStarted(Duration.ofSeconds(5))).isTrue();
        assertThat(handlerCalls).hasValue(1);
        observed.clear();

        Throwable thrown = catchThrowable(() -> liveFeed.accept(replayed));

        assertThat(escaped.get()).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(thrown).isSameAs(escaped.get());
        assertThat(handlerCalls).hasValue(1);
        assertThat(outcomeOf(replayed)).containsExactly(RoutingOutcome.DELIVERED);
    }

    @Test
    void a_handler_whose_reentrant_accept_is_refused_after_the_catch_up_failed_for_good_reports_refused_from_accept_or_defer() throws Exception {
        CloudEvent first = event("1");
        CloudEvent second = event("2");
        CountDownLatch handlerStarted = new CountDownLatch(1);
        AtomicReference<Throwable> escaped = new AtomicReference<>();
        AtomicReference<Boolean> readyWhileHandlerRuns = new AtomicReference<>();
        // The marker write is held until the handler runs, then fails, so the handover is live while the handler runs
        CheckpointStorage failingMarker = markerStorage(handlerStarted, false);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(), liveFeed, failingMarker);
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            readyWhileHandlerRuns.set(model.isReadyForLiveDelivery("sub"));
            handlerStarted.countDown();
            awaitUntil(() -> !model.isReadyForLiveDelivery("sub"));
            feedBack(second, escaped);
        });
        // Live is reached before the marker write, which is held, so this call is delivered rather than deferred
        awaitUntil(() -> model.isReadyForLiveDelivery("sub"));

        AtomicReference<RoutingOutcome> outcome = new AtomicReference<>();
        Throwable thrown = catchThrowable(() -> outcome.set(liveFeed.acceptOrDefer(first)));

        assertThat(thrown).isNull();
        assertThat(outcome).hasValue(RoutingOutcome.REFUSED);
        assertThat(readyWhileHandlerRuns).hasValue(true);
        assertThat(escaped.get()).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.REFUSED);
    }

    @Test
    void a_handler_that_wraps_the_refusal_of_its_reentrant_accept_after_the_catch_up_failed_for_good_reports_refused_from_accept_or_defer() throws Exception {
        CloudEvent first = event("1");
        AtomicReference<PreDispatchRefusalException> caught = new AtomicReference<>();

        AtomicReference<RoutingOutcome> outcome = new AtomicReference<>();
        Throwable thrown = catchThrowable(() -> outcome.set(offerWhileCatchUpFailsForGood(first, caught, refusal -> new IllegalStateException("wrapped", refusal))));

        assertThat(thrown).isNull();
        assertThat(outcome).hasValue(RoutingOutcome.REFUSED);
        assertThat(caught.get()).isNotNull();
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.REFUSED);
    }

    @Test
    void a_handler_that_throws_its_own_exception_after_its_reentrant_accept_was_refused_after_the_catch_up_failed_for_good_reports_refused_from_accept_or_defer() throws Exception {
        CloudEvent first = event("1");
        AtomicReference<PreDispatchRefusalException> caught = new AtomicReference<>();

        AtomicReference<RoutingOutcome> outcome = new AtomicReference<>();
        Throwable thrown = catchThrowable(() -> outcome.set(offerWhileCatchUpFailsForGood(first, caught, refusal -> new IllegalArgumentException("own"))));

        assertThat(thrown).isNull();
        assertThat(outcome).hasValue(RoutingOutcome.REFUSED);
        assertThat(caught.get()).isNotNull();
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.REFUSED);
    }

    @Test
    void a_handler_of_a_cancelled_and_resubscribed_subscription_whose_old_handover_failed_for_good_reports_not_deliverable_from_accept_or_defer_and_leaves_the_new_subscription_live() throws Exception {
        CloudEvent first = event("1");
        CloudEvent second = event("2");
        CloudEvent third = event("3");
        CountDownLatch oldHandlerStarted = new CountDownLatch(1);
        CountDownLatch oldHandlerFedBack = new CountDownLatch(1);
        CountDownLatch releaseOldHandler = new CountDownLatch(1);
        AtomicReference<Throwable> kept = new AtomicReference<>();
        List<CloudEvent> newHandlerEvents = new CopyOnWriteArrayList<>();
        // Only the first marker write fails, so the subscription made after the cancel reaches live
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(), liveFeed, markerStorage(oldHandlerStarted, true));
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            oldHandlerStarted.countDown();
            awaitUntil(() -> !model.isReadyForLiveDelivery("sub"));
            try {
                liveFeed.accept(second);
            } catch (PreDispatchRefusalException refusal) {
                kept.set(refusal);
            }
            oldHandlerFedBack.countDown();
            await(releaseOldHandler);
            throw (PreDispatchRefusalException) kept.get();
        });
        awaitUntil(() -> model.isReadyForLiveDelivery("sub"));
        AtomicReference<RoutingOutcome> outcome = new AtomicReference<>();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread oldCall = new Thread(() -> {
            try {
                outcome.set(liveFeed.acceptOrDefer(first));
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        oldCall.setDaemon(true);
        oldCall.start();
        await(oldHandlerFedBack);

        model.cancelSubscription("sub");
        assertThat(model.subscribe("sub", null, StartAt.subscriptionModelDefault(), newHandlerEvents::add)
                .waitUntilStarted(Duration.ofSeconds(5))).isTrue();
        releaseOldHandler.countDown();
        oldCall.join(TimeUnit.SECONDS.toMillis(10));

        assertThat(oldCall.isAlive()).as("the call the old handler runs in did not return in time").isFalse();
        assertThat(kept.get()).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(thrown).hasValue(null);
        assertThat(outcome).hasValue(RoutingOutcome.NOT_DELIVERABLE);
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
        assertThat(liveFeed.acceptOrDefer(third)).isEqualTo(RoutingOutcome.DELIVERED);
        assertThat(newHandlerEvents).containsExactly(third);
    }

    @Test
    void a_handler_that_throws_its_own_exception_after_the_subscription_was_cancelled_reports_delivered_and_rethrows_it_from_accept() throws Exception {
        CloudEvent first = event("1");
        IllegalArgumentException own = new IllegalArgumentException("own");

        CallResult result = callWhoseHandlerThrowsAfterTheSubscriptionEnds(first, own, false, false, model -> model.cancelSubscription("sub"));

        assertThat(result.thrown()).isSameAs(own);
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.DELIVERED);
    }

    @Test
    void a_handler_that_throws_its_own_exception_after_the_subscription_was_cancelled_reports_delivered_and_rethrows_it_from_accept_or_defer() throws Exception {
        CloudEvent first = event("1");
        IllegalArgumentException own = new IllegalArgumentException("own");

        CallResult result = callWhoseHandlerThrowsAfterTheSubscriptionEnds(first, own, true, false, model -> model.cancelSubscription("sub"));

        assertThat(result.thrown()).isSameAs(own);
        assertThat(result.outcome()).isNull();
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.DELIVERED);
    }

    @Test
    void a_handler_that_throws_its_own_exception_after_the_model_was_shut_down_reports_delivered_and_rethrows_it_from_accept() throws Exception {
        CloudEvent first = event("1");
        IllegalArgumentException own = new IllegalArgumentException("own");

        CallResult result = callWhoseHandlerThrowsAfterTheSubscriptionEnds(first, own, false, false, CatchupThenPushSubscriptionModel::shutdown);

        assertThat(result.thrown()).isSameAs(own);
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.DELIVERED);
    }

    @Test
    void a_handler_that_throws_its_own_exception_after_the_model_was_shut_down_reports_delivered_and_rethrows_it_from_accept_or_defer() throws Exception {
        CloudEvent first = event("1");
        IllegalArgumentException own = new IllegalArgumentException("own");

        CallResult result = callWhoseHandlerThrowsAfterTheSubscriptionEnds(first, own, true, false, CatchupThenPushSubscriptionModel::shutdown);

        assertThat(result.thrown()).isSameAs(own);
        assertThat(result.outcome()).isNull();
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.DELIVERED);
    }

    @Test
    void a_handler_that_throws_its_own_exception_after_the_catch_up_failed_for_good_and_the_subscription_was_cancelled_reports_not_deliverable_from_accept_or_defer() throws Exception {
        CloudEvent first = event("1");

        CallResult result = callWhoseHandlerThrowsAfterTheSubscriptionEnds(first, new IllegalArgumentException("own"), true, true, model -> model.cancelSubscription("sub"));

        assertThat(result.thrown()).isNull();
        assertThat(result.outcome()).isEqualTo(RoutingOutcome.NOT_DELIVERABLE);
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    @Test
    void a_handler_that_throws_its_own_exception_after_the_catch_up_failed_for_good_and_the_model_was_shut_down_reports_not_deliverable_from_accept_or_defer() throws Exception {
        CloudEvent first = event("1");

        CallResult result = callWhoseHandlerThrowsAfterTheSubscriptionEnds(first, new IllegalArgumentException("own"), true, true, CatchupThenPushSubscriptionModel::shutdown);

        assertThat(result.thrown()).isNull();
        assertThat(result.outcome()).isEqualTo(RoutingOutcome.NOT_DELIVERABLE);
        assertThat(outcomeOf(first)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    @Test
    void a_call_the_handover_refuses_before_its_handler_runs_reports_not_deliverable_from_accept_also_when_the_subscription_was_cancelled_meanwhile() throws Exception {
        CallResult result = callRefusedBeforeItsHandlerRunsWhileTheSubscriptionIsCancelled(false);

        assertThat(result.thrown()).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(observed).extracting(Observed::outcome).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    @Test
    void a_call_the_handover_refuses_before_its_handler_runs_reports_not_deliverable_from_accept_or_defer_also_when_the_subscription_was_cancelled_meanwhile() throws Exception {
        CallResult result = callRefusedBeforeItsHandlerRunsWhileTheSubscriptionIsCancelled(true);

        assertThat(result.thrown()).isNull();
        assertThat(result.outcome()).isEqualTo(RoutingOutcome.NOT_DELIVERABLE);
        assertThat(observed).extracting(Observed::outcome).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    private record CallResult(RoutingOutcome outcome, Throwable thrown) {
    }

    // The handover asks the event for its id to decide the call, and the event answers none, so the handover refuses
    // the call without running the handler. The cancel runs while the handover waits for that answer.
    private CallResult callRefusedBeforeItsHandlerRunsWhileTheSubscriptionIsCancelled(boolean viaAcceptOrDefer) throws Exception {
        CountDownLatch idRequested = new CountDownLatch(1);
        CountDownLatch releaseId = new CountDownLatch(1);
        AtomicInteger handlerCalls = new AtomicInteger();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(), liveFeed, null);
        assertThat(model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> handlerCalls.incrementAndGet())
                .waitUntilStarted(Duration.ofSeconds(5))).isTrue();
        CloudEvent withoutId = eventWithoutId(() -> {
            if (Arrays.stream(Thread.currentThread().getStackTrace()).anyMatch(frame -> frame.getClassName().equals(BlockingHandover.class.getName()))) {
                idRequested.countDown();
                await(releaseId);
            }
        });
        AtomicReference<RoutingOutcome> outcome = new AtomicReference<>();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread call = new Thread(() -> {
            try {
                if (viaAcceptOrDefer) {
                    outcome.set(liveFeed.acceptOrDefer(withoutId));
                } else {
                    liveFeed.accept(withoutId);
                }
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        call.setDaemon(true);
        call.start();
        await(idRequested);

        model.cancelSubscription("sub");
        releaseId.countDown();
        call.join(TimeUnit.SECONDS.toMillis(10));

        assertThat(call.isAlive()).as("the call did not return in time").isFalse();
        assertThat(handlerCalls).hasValue(0);
        return new CallResult(outcome.get(), thrown.get());
    }

    // The handler blocks on another thread until the subscription has ended, then throws the given exception. With
    // failsForGood the catch-up has failed for good by the time the subscription ends.
    private CallResult callWhoseHandlerThrowsAfterTheSubscriptionEnds(CloudEvent event, RuntimeException own, boolean viaAcceptOrDefer, boolean failsForGood,
                                                                      Consumer<CatchupThenPushSubscriptionModel> endSubscription) {
        CountDownLatch handlerStarted = new CountDownLatch(1);
        CountDownLatch handlerSettled = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(), liveFeed,
                failsForGood ? markerStorage(handlerStarted, false) : null);
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            handlerStarted.countDown();
            if (failsForGood) {
                awaitUntil(() -> !model.isReadyForLiveDelivery("sub"));
            }
            handlerSettled.countDown();
            await(releaseHandler);
            throw own;
        });
        // Live is reached before the held marker write, so the call is delivered rather than deferred
        awaitUntil(() -> model.isReadyForLiveDelivery("sub"));
        AtomicReference<RoutingOutcome> outcome = new AtomicReference<>();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread call = new Thread(() -> {
            try {
                if (viaAcceptOrDefer) {
                    outcome.set(liveFeed.acceptOrDefer(event));
                } else {
                    liveFeed.accept(event);
                }
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        call.setDaemon(true);
        call.start();
        await(handlerSettled);

        endSubscription.accept(model);
        releaseHandler.countDown();
        try {
            call.join(TimeUnit.SECONDS.toMillis(10));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        assertThat(call.isAlive()).as("the call the handler runs in did not return in time").isFalse();
        return new CallResult(outcome.get(), thrown.get());
    }

    // The handler feeds a second event back once the catch-up has failed for good, keeps the refusal it gets and throws what mapped says
    private RoutingOutcome offerWhileCatchUpFailsForGood(CloudEvent first, AtomicReference<PreDispatchRefusalException> caught,
                                                         Function<PreDispatchRefusalException, RuntimeException> mapped) {
        CloudEvent second = event("2");
        CountDownLatch handlerStarted = new CountDownLatch(1);
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(), liveFeed, markerStorage(handlerStarted, false));
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> {
            handlerStarted.countDown();
            awaitUntil(() -> !model.isReadyForLiveDelivery("sub"));
            try {
                liveFeed.accept(second);
            } catch (PreDispatchRefusalException refusal) {
                caught.set(refusal);
                throw mapped.apply(refusal);
            }
        });
        // Live is reached before the marker write, which is held, so this call is delivered rather than deferred
        awaitUntil(() -> model.isReadyForLiveDelivery("sub"));
        return liveFeed.acceptOrDefer(first);
    }

    // The first save waits for the handler to start and then fails, later saves succeed when onlyTheFirstFails
    private static CheckpointStorage markerStorage(CountDownLatch handlerStarted, boolean onlyTheFirstFails) {
        AtomicInteger saves = new AtomicInteger();
        return new CheckpointStorage() {
            @Override
            public Checkpoint read(String subscriptionId) {
                return null;
            }

            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                if (saves.getAndIncrement() > 0 && onlyTheFirstFails) {
                    return checkpoint;
                }
                await(handlerStarted);
                throw new IllegalStateException("marker write failed");
            }

            @Override
            public OptionalLong writeVersion(String subscriptionId) {
                return OptionalLong.empty();
            }

            @Override
            public void delete(String subscriptionId) {
            }

            @Override
            public boolean exists(String subscriptionId) {
                return false;
            }
        };
    }

    private void subscribeLive(Consumer<CloudEvent> handler) throws Exception {
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(), liveFeed, null);
        assertThat(model.subscribe("sub", null, StartAt.subscriptionModelDefault(), handler::accept)
                .waitUntilStarted(Duration.ofSeconds(5))).isTrue();
    }

    private void feedBack(CloudEvent f, AtomicReference<Throwable> escaped) {
        try {
            liveFeed.accept(f);
        } catch (Throwable t) {
            escaped.set(t);
            throw t;
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting for the latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void awaitUntil(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for the condition");
            }
            Thread.yield();
        }
    }

    private static void eventually(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.yield();
        }
    }

    private List<RoutingOutcome> outcomeOf(CloudEvent event) {
        List<RoutingOutcome> outcomes = new ArrayList<>();
        for (Observed o : observed) {
            if (o.event() == event) {
                outcomes.add(o.outcome());
            }
        }
        return outcomes;
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }

    // The builder refuses a null id, so the event is a delegating view of a valid one
    private static CloudEvent eventWithoutId() {
        return eventWithoutId(() -> {
        });
    }

    private static CloudEvent eventWithoutId(Runnable beforeAnsweringNone) {
        CloudEvent delegate = event("unused");
        return new CloudEvent() {
            @Override
            public CloudEventData getData() {
                return delegate.getData();
            }

            @Override
            public SpecVersion getSpecVersion() {
                return delegate.getSpecVersion();
            }

            @Override
            public String getId() {
                beforeAnsweringNone.run();
                return null;
            }

            @Override
            public String getType() {
                return delegate.getType();
            }

            @Override
            public URI getSource() {
                return delegate.getSource();
            }

            @Override
            public String getDataContentType() {
                return delegate.getDataContentType();
            }

            @Override
            public URI getDataSchema() {
                return delegate.getDataSchema();
            }

            @Override
            public String getSubject() {
                return delegate.getSubject();
            }

            @Override
            public OffsetDateTime getTime() {
                return delegate.getTime();
            }

            @Override
            public Object getAttribute(String attributeName) {
                return "id".equals(attributeName) ? null : delegate.getAttribute(attributeName);
            }

            @Override
            public Object getExtension(String extensionName) {
                return delegate.getExtension(extensionName);
            }

            @Override
            public Set<String> getExtensionNames() {
                return delegate.getExtensionNames();
            }
        };
    }
}

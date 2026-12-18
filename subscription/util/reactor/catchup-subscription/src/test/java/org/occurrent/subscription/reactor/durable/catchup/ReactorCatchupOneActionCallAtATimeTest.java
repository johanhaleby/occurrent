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

package org.occurrent.subscription.reactor.durable.catchup;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReadScope;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReads;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.DcbSubscriptionFilter;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * For one subscription id at most one call of the action runs at a time, on the DCB model, and on the dispatcher whose
 * stream, DCB and agnostic models share the slot of an id. A stop or a cancel does not cancel a call that already runs,
 * so a relaunch or a subscribe that replaces the subscription on another route waits for it, while the life-cycle calls
 * return at once and other ids carry on.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupOneActionCallAtATimeTest {

    private static final String ID = "sub";
    private static final Duration DEADLINE = Duration.ofSeconds(5);
    private static final Duration HELD_FOR = Duration.ofMillis(300);
    private static final ExecutorService CALLS = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "action-call");
        thread.setDaemon(true);
        return thread;
    });

    @Test
    void the_dcb_model_calls_the_action_again_after_a_stop_and_start_true_only_once_the_call_the_stop_left_running_ended() {
        WrappedModel wrapped = new WrappedModel();
        ReactorDcbCatchupSubscriptionModel catchup = new ReactorDcbCatchupSubscriptionModel(wrapped, new ThreeEventDcbStore());
        Calls calls = new Calls("e1");
        catchup.subscribe(ID, DcbSubscriptionFilter.filter(DcbCriteria.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), calls.ignoringCancellation());
        awaitLatch(calls.inside);

        catchup.stop();
        returnsWithin("start(true)", () -> {
            catchup.start(true);
            return null;
        });

        assertStaysFor(HELD_FOR, () -> assertThat(calls.entered).as("calls entered while the first call is held").containsExactly("e1"));
        calls.release.countDown();
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(calls.entered).as("calls entered once the first call ended").containsExactly("e1", "e1", "e2", "e3"));
        assertThat(calls.mostRunningAtOnce.get()).as("most calls of the action running at once").isEqualTo(1);
    }

    @Test
    void the_dispatcher_calls_the_action_of_a_stream_subscription_again_after_a_stop_and_start_true_only_once_the_call_the_stop_left_running_ended() {
        WrappedModel wrapped = new WrappedModel();
        ReactorCatchupSubscriptionModel catchup = dispatcher(wrapped);
        Calls calls = new Calls("e1");
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), calls.ignoringCancellation());
        awaitLatch(calls.inside);

        catchup.stop();
        returnsWithin("start(true)", () -> {
            catchup.start(true);
            return null;
        });

        assertStaysFor(HELD_FOR, () -> assertThat(calls.entered).as("calls entered while the first call is held").containsExactly("e1"));
        calls.release.countDown();
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(calls.entered).as("calls entered once the first call ended").containsExactly("e1", "e1", "e2", "e3"));
        assertThat(calls.mostRunningAtOnce.get()).as("most calls of the action running at once").isEqualTo(1);
    }

    @Test
    void the_dispatcher_calls_the_action_of_a_dcb_subscription_again_after_a_stop_and_start_true_only_once_the_call_the_stop_left_running_ended() {
        WrappedModel wrapped = new WrappedModel();
        ReactorCatchupSubscriptionModel catchup = dispatcher(wrapped);
        Calls calls = new Calls("e1");
        catchup.subscribe(ID, DcbSubscriptionFilter.filter(DcbCriteria.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), calls.ignoringCancellation());
        awaitLatch(calls.inside);

        catchup.stop();
        returnsWithin("start(true)", () -> {
            catchup.start(true);
            return null;
        });

        assertStaysFor(HELD_FOR, () -> assertThat(calls.entered).as("calls entered while the first call is held").containsExactly("e1"));
        calls.release.countDown();
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(calls.entered).as("calls entered once the first call ended").containsExactly("e1", "e1", "e2", "e3"));
        assertThat(calls.mostRunningAtOnce.get()).as("most calls of the action running at once").isEqualTo(1);
    }

    @Test
    void a_cancel_returns_while_the_call_runs_and_a_subscribe_of_the_id_on_another_route_calls_the_action_only_once_that_call_ended_while_another_subscription_keeps_delivering() {
        WrappedModel wrapped = new WrappedModel();
        ReactorCatchupSubscriptionModel catchup = dispatcher(wrapped);
        Calls calls = new Calls("e1");
        List<String> deliveredToY = new CopyOnWriteArrayList<>();
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), calls.ignoringCancellation());
        awaitLatch(calls.inside);
        catchup.subscribe("y", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> deliveredToY.add(cloudEvent.getId())));
        await().atMost(DEADLINE).until(() -> wrapped.liveActions.containsKey("y"));

        returnsWithin("cancelSubscription(sub)", () -> catchup.cancelSubscription(ID).block(DEADLINE));
        returnsWithin("subscribe(sub) on the DCB route", () -> catchup.subscribe(ID, DcbSubscriptionFilter.filter(DcbCriteria.all()),
                StartAt.checkpoint(GlobalCheckpoint.of(0)), calls.ignoringCancellation()));
        wrapped.liveActions.get("y").apply(liveEvent()).block(DEADLINE);

        assertThat(deliveredToY).as("events the other subscription got while the call of sub is held").containsExactly("e1", "e2", "e3", "live");
        assertStaysFor(HELD_FOR, () -> assertThat(calls.entered).as("calls entered while the first call is held").containsExactly("e1"));
        calls.release.countDown();
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(calls.entered).as("calls entered once the first call ended").containsExactly("e1", "e1", "e2", "e3"));
        assertThat(calls.mostRunningAtOnce.get()).as("most calls of the action running at once").isEqualTo(1);
    }

    private static ReactorCatchupSubscriptionModel dispatcher(WrappedModel wrapped) {
        return new ReactorCatchupSubscriptionModel(wrapped, new ThreeEventReader(), new ThreeEventDcbStore(), DcbCriteria.all(), Filter.all(), 100, 100);
    }

    // The call that a stop or a cancel does not end. Blocks the first call for the held event until release, and counts
    // how many calls run at once.
    private static final class Calls {
        final CountDownLatch inside = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final List<String> entered = new CopyOnWriteArrayList<>();
        final AtomicInteger mostRunningAtOnce = new AtomicInteger();
        private final AtomicInteger running = new AtomicInteger();
        private final AtomicBoolean unheld = new AtomicBoolean();
        private final String heldEvent;

        Calls(String heldEvent) {
            this.heldEvent = heldEvent;
        }

        // Runs on a thread of its own and ignores a cancel of the Mono, as an action that waits for I/O does
        Function<CloudEvent, Mono<Void>> ignoringCancellation() {
            return cloudEvent -> Mono.fromFuture(() -> CompletableFuture.runAsync(() -> call(cloudEvent), CALLS));
        }

        private void call(CloudEvent cloudEvent) {
            int now = running.incrementAndGet();
            mostRunningAtOnce.accumulateAndGet(now, Math::max);
            try {
                entered.add(cloudEvent.getId());
                if (heldEvent.equals(cloudEvent.getId()) && unheld.compareAndSet(false, true)) {
                    inside.countDown();
                    awaitLatch(release);
                }
            } finally {
                running.decrementAndGet();
            }
        }
    }

    // Repeats the assertion for the whole duration, so a call that arrives at any point in it fails the test on the
    // assertion itself rather than on a timeout
    private static void assertStaysFor(Duration duration, Runnable assertion) {
        long end = System.nanoTime() + duration.toNanos();
        do {
            assertion.run();
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        } while (System.nanoTime() < end);
    }

    private static <T> @Nullable T returnsWithin(String call, Supplier<@Nullable T> supplier) {
        CompletableFuture<T> returned = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                returned.complete(supplier.get());
            } catch (Throwable t) {
                returned.completeExceptionally(t);
            }
        }, "lifecycle-call");
        thread.setDaemon(true);
        thread.start();
        try {
            return returned.get(DEADLINE.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new AssertionError(call + " did not return within " + DEADLINE.toSeconds() + " seconds while a call of the action was held, its thread is " + thread.getState());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        } catch (ExecutionException e) {
            throw new AssertionError(call + " failed", e.getCause());
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(DEADLINE.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("the latch was not counted down within " + DEADLINE.toSeconds() + " seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static CloudEvent event(String id, long position) {
        return OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("type")
                .build(), position);
    }

    private static CloudEvent liveEvent() {
        return event("live", 4);
    }

    private static List<CloudEvent> eventsIn(PositionRange range) {
        long from = range.afterPosition().orElse(0L) + 1;
        long to = Math.min(range.upToPosition().orElse(3L), 3L);
        return LongStream.rangeClosed(from, to).boxed().map(position -> event("e" + position, position)).toList();
    }

    // Three events at positions 1 to 3
    private static final class ThreeEventReader implements PositionOrderedReader, CatchupReads {
        @Override
        public Mono<CatchupReadScope> openCatchupReadScope(@Nullable String notBefore) {
            return CatchupReads.unscoped(this).openCatchupReadScope(notBefore);
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return Flux.fromIterable(eventsIn(range));
        }

        @Override
        public Mono<Long> currentPosition() {
            return Mono.just(3L);
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    private static final class ThreeEventDcbStore implements DcbEventStore, DcbCatchupReads {
        @Override
        public Mono<DcbCatchupReadScope> openDcbCatchupReadScope(@Nullable String notBefore) {
            return DcbCatchupReads.unscoped(this).openDcbCatchupReadScope(notBefore);
        }

        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            return Mono.just(new DcbEventStream(eventsIn(options.positionRange()), 3, DcbConsistencyToken.of(criteria, 3)));
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events) {
            return Mono.error(new AssertionError("nothing is appended"));
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
            return Mono.error(new AssertionError("nothing is appended"));
        }
    }

    // A named subscription model that keeps the action it was handed, so a test can deliver live events itself
    private static final class WrappedModel implements CheckpointAwareSubscriptionModel, SubscriptionModel {
        static final Checkpoint TOKEN = new StringBasedCheckpoint("token");
        final Map<String, Function<CloudEvent, Mono<Void>>> liveActions = new ConcurrentHashMap<>();
        private final Set<String> paused = ConcurrentHashMap.newKeySet();

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return Mono.just(TOKEN);
        }

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return Mono.just(TOKEN);
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.error(new AssertionError("The cold primitive must not be used by the named catch-up path"));
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            liveActions.put(subscriptionId, action);
            return handle(subscriptionId);
        }

        @Override
        public Mono<Void> cancelSubscription(String subscriptionId) {
            liveActions.remove(subscriptionId);
            paused.remove(subscriptionId);
            return Mono.empty();
        }

        @Override
        public void stop() {
            paused.addAll(liveActions.keySet());
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            if (resumeSubscriptionsAutomatically) {
                paused.clear();
            }
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return liveActions.containsKey(subscriptionId) && !paused.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            paused.remove(subscriptionId);
            return handle(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            paused.add(subscriptionId);
        }

        private static Subscription handle(String subscriptionId) {
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public Mono<Void> waitUntilStarted() {
                    return Mono.empty();
                }
            };
        }
    }
}

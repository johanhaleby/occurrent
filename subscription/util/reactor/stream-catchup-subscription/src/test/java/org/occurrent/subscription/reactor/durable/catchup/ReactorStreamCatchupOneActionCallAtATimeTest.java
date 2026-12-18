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
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * For one subscription id at most one call of the action runs at a time, whether the replay, a relaunch of the replay
 * after a stop, a resume or the live delivery of the wrapped model makes it. A stop or a cancel does not cancel a call
 * that already runs, so the next call waits for it, while the life-cycle calls return at once and other ids carry on.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorStreamCatchupOneActionCallAtATimeTest {

    private static final String ID = "sub";
    private static final Duration DEADLINE = Duration.ofSeconds(5);
    private static final Duration HELD_FOR = Duration.ofMillis(300);
    private static final ExecutorService CALLS = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "action-call");
        thread.setDaemon(true);
        return thread;
    });

    @Test
    void start_true_after_a_stop_returns_while_the_call_the_stop_left_running_is_held_and_the_replay_calls_the_action_again_only_after_it_ended() {
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new ImmediateReader());
        Calls calls = new Calls("e1");
        subscribe(catchup, ID, calls.ignoringCancellation());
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
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(catchup.isRunning(ID)).as("isRunning(sub) once the replay handed over").isTrue());
    }

    @Test
    void a_relaunched_call_that_blocks_on_a_resource_the_previous_call_releases_in_usingWhen_cleanup_gets_it() {
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new ImmediateReader());
        Semaphore permit = new Semaphore(1);
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean firstCall = new AtomicBoolean(true);
        AtomicReference<@Nullable Boolean> relaunchedCallGotThePermit = new AtomicReference<>();
        subscribe(catchup, ID, cloudEvent -> {
            if (!"e1".equals(cloudEvent.getId())) {
                return Mono.empty();
            }
            if (firstCall.compareAndSet(true, false)) {
                return Mono.usingWhen(
                        Mono.fromFuture(() -> CompletableFuture.runAsync(() -> {
                            permit.acquireUninterruptibly();
                            inside.countDown();
                            awaitLatch(release);
                        }, CALLS)).thenReturn("permit"),
                        held -> Mono.<Void>empty(),
                        held -> Mono.fromRunnable(permit::release));
            }
            try {
                boolean got = permit.tryAcquire(2, TimeUnit.SECONDS);
                relaunchedCallGotThePermit.set(got);
                if (got) {
                    permit.release();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            return Mono.empty();
        });
        awaitLatch(inside);
        catchup.stop();
        returnsWithin("start(true)", () -> {
            catchup.start(true);
            return null;
        });

        release.countDown();

        await().atMost(DEADLINE).until(() -> relaunchedCallGotThePermit.get() != null);
        assertThat(relaunchedCallGotThePermit).as("whether the relaunched call got the permit the previous call releases in usingWhen cleanup").hasValue(true);
    }

    @Test
    void resuming_a_stopped_subscription_returns_while_the_call_the_stop_left_running_is_held_and_the_replay_calls_the_action_again_only_after_it_ended() {
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new ImmediateReader());
        Calls calls = new Calls("e1");
        subscribe(catchup, ID, calls.ignoringCancellation());
        awaitLatch(calls.inside);

        catchup.stop();
        returnsWithin("resumeSubscription(sub)", () -> catchup.resumeSubscription(ID));

        assertStaysFor(HELD_FOR, () -> assertThat(calls.entered).as("calls entered while the first call is held").containsExactly("e1"));
        calls.release.countDown();
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(calls.entered).as("calls entered once the first call ended").containsExactly("e1", "e1", "e2", "e3"));
        assertThat(calls.mostRunningAtOnce.get()).as("most calls of the action running at once").isEqualTo(1);
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(catchup.isRunning(ID)).as("isRunning(sub) once the replay handed over").isTrue());
    }

    @Test
    void start_true_returns_while_an_action_that_blocks_the_thread_of_the_replay_is_held_and_the_replay_calls_the_action_again_only_after_it_ended() {
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new ImmediateReader());
        Calls calls = new Calls("e1");
        CompletableFuture<Subscription> subscribing = new CompletableFuture<>();
        daemon("subscribe", () -> subscribing.complete(subscribe(catchup, ID, calls.blockingTheCaller())));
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
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(subscribing).as("the subscribe whose thread the action blocked").isCompleted());
    }

    @Test
    void a_relaunch_announces_no_catch_up_and_reads_nothing_while_the_call_the_stop_left_running_is_held() {
        WrappedModel wrapped = new WrappedModel();
        CountingReader reader = new CountingReader();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        AtomicInteger catchupsStarted = new AtomicInteger();
        catchup.listenForCatchup(ID, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                catchupsStarted.incrementAndGet();
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        Calls calls = new Calls("e1");
        subscribe(catchup, ID, calls.ignoringCancellation());
        awaitLatch(calls.inside);
        int catchupsBeforeTheStop = catchupsStarted.get();
        int readsBeforeTheStop = reader.reads.get();

        catchup.stop();
        returnsWithin("start(true)", () -> {
            catchup.start(true);
            return null;
        });

        assertStaysFor(HELD_FOR, () -> {
            assertThat(catchupsStarted.get()).as("catch-ups announced while the first call is held").isEqualTo(catchupsBeforeTheStop);
            assertThat(reader.reads.get()).as("reads started while the first call is held").isEqualTo(readsBeforeTheStop);
        });
        calls.release.countDown();
        await().atMost(DEADLINE).untilAsserted(() -> {
            assertThat(catchupsStarted.get()).as("catch-ups announced once the first call ended").isEqualTo(catchupsBeforeTheStop + 1);
            assertThat(reader.reads.get()).as("reads started once the first call ended").isGreaterThan(readsBeforeTheStop);
        });
    }

    @Test
    void a_cancel_made_by_the_action_that_waits_for_it_returns_and_the_action_ends_while_another_subscription_keeps_delivering() {
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new ImmediateReader());
        AtomicBoolean cancelReturned = new AtomicBoolean();
        AtomicBoolean actionReturned = new AtomicBoolean();
        List<String> deliveredToY = new CopyOnWriteArrayList<>();

        CompletableFuture<Subscription> subscribing = new CompletableFuture<>();
        daemon("subscribe-x", () -> subscribing.complete(subscribe(catchup, ID, cloudEvent -> {
            catchup.cancelSubscription(ID).block(DEADLINE);
            cancelReturned.set(true);
            actionReturned.set(true);
            return Mono.empty();
        })));
        subscribe(catchup, "y", cloudEvent -> Mono.fromRunnable(() -> deliveredToY.add(cloudEvent.getId())));

        await().atMost(DEADLINE).untilAsserted(() -> {
            assertThat(cancelReturned).as("the cancel the action waited for returned").isTrue();
            assertThat(actionReturned).as("the action returned").isTrue();
            assertThat(deliveredToY).as("events the other subscription got").containsExactly("e1", "e2", "e3");
            assertThat(subscribing).as("the subscribe of the cancelled subscription").isCompleted();
        });
    }

    @Test
    void a_second_live_call_for_a_handed_over_subscription_waits_for_the_first_one_to_end() {
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new ImmediateReader());
        Calls calls = new Calls("live");
        subscribe(catchup, ID, calls.ignoringCancellation());
        await().atMost(DEADLINE).until(() -> wrapped.liveActions.containsKey(ID));
        Function<CloudEvent, Mono<Void>> live = wrapped.liveActions.get(ID);

        live.apply(liveEvent()).subscribe();
        awaitLatch(calls.inside);
        live.apply(liveEvent()).subscribe();

        assertStaysFor(HELD_FOR, () -> assertThat(calls.entered).as("live calls entered while the first is held").endsWith("live").hasSize(4));
        calls.release.countDown();
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(calls.entered).as("calls entered once the first live call ended").containsExactly("e1", "e2", "e3", "live", "live"));
        assertThat(calls.mostRunningAtOnce.get()).as("most calls of the action running at once").isEqualTo(1);
    }

    @Test
    void a_second_live_call_for_a_subscription_that_went_straight_to_live_waits_for_the_first_one_to_end() {
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new ImmediateReader());
        Calls calls = new Calls("live");
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.now(), calls.ignoringCancellation());
        Function<CloudEvent, Mono<Void>> live = wrapped.liveActions.get(ID);
        assertThat(live).as("the live action the wrapped model got").isNotNull();

        live.apply(liveEvent()).subscribe();
        awaitLatch(calls.inside);
        live.apply(liveEvent()).subscribe();

        assertStaysFor(HELD_FOR, () -> assertThat(calls.entered).as("live calls entered while the first is held").containsExactly("live"));
        calls.release.countDown();
        await().atMost(DEADLINE).untilAsserted(() -> assertThat(calls.entered).as("calls entered once the first live call ended").containsExactly("live", "live"));
        assertThat(calls.mostRunningAtOnce.get()).as("most calls of the action running at once").isEqualTo(1);
    }

    private static Subscription subscribe(ReactorStreamCatchupSubscriptionModel catchup, String subscriptionId, Function<CloudEvent, Mono<Void>> action) {
        return catchup.subscribe(subscriptionId, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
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

        Function<CloudEvent, Mono<Void>> blockingTheCaller() {
            return cloudEvent -> {
                call(cloudEvent);
                return Mono.empty();
            };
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
        Thread thread = daemon("lifecycle-call", () -> returned.complete(supplier.get()));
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

    private static Thread daemon(String name, Runnable work) {
        Thread thread = new Thread(work, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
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

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("type")
                .build();
    }

    private static CloudEvent liveEvent() {
        return OccurrentCloudEventExtension.withPosition(event("live"), 4);
    }

    // Three events at positions 1 to 3, read at once
    private static class ImmediateReader implements UnscopedPositionOrderedReader {
        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            long from = range.afterPosition().orElse(0L) + 1;
            long to = Math.min(range.upToPosition().orElse(3L), 3L);
            return Flux.fromStream(LongStream.rangeClosed(from, to).boxed().map(position -> event("e" + position)));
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

    private static final class CountingReader extends ImmediateReader {
        final AtomicInteger reads = new AtomicInteger();

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return Flux.defer(() -> {
                reads.incrementAndGet();
                return super.readInPositionOrder(filter, range);
            });
        }
    }

    // A named subscription model that keeps the action it was handed, so a test can deliver live events itself
    private static final class WrappedModel implements CheckpointAwareSubscriptionModel, SubscriptionModel {
        static final Checkpoint TOKEN = new StringBasedCheckpoint("token");
        final Map<String, Function<CloudEvent, Mono<Void>>> liveActions = new ConcurrentHashMap<>();
        private final java.util.Set<String> paused = ConcurrentHashMap.newKeySet();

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

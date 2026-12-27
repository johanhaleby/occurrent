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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.saga.InMemorySagaStateStore;
import org.occurrent.dsl.saga.Saga;
import org.occurrent.dsl.saga.SagaEffect;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.SagaStateStoreActivations;
import org.occurrent.dsl.saga.SagaStateStoreQueries;
import org.occurrent.dsl.saga.SagaStateStoreSkippedInputs;
import org.occurrent.dsl.saga.blocking.SagaSubscription.ReleaseResult;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.Subscribable;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

@DisplayName("A saga instance whose release is stalled on a command that does not return")
@DisplayNameGeneration(ReplaceUnderscores.class)
class SagaStalledReleaseDoesNotHoldUpOtherInstancesTest {

    private static final String STALLED = "o1";
    private static final String HEALTHY = "o2";
    private static final String TIMED = "o3";
    private static final String TIMER = "expiry";
    private static final Duration BUDGET = Duration.ofMinutes(1);
    private static final Duration WAIT = Duration.ofSeconds(2);
    // Many polls 20 ms apart, any of which would replay the other instance if it did not wait
    private static final Duration HELD = Duration.ofMillis(500);
    private static final SagaRunnerConfig CONFIG = SagaRunnerConfig.defaults().withQuarantineAfter(BUDGET)
            .withTimerPollInterval(Duration.ofMillis(20))
            .withRedeliveryDetection(RedeliveryDetection.BEST_EFFORT);

    sealed interface OrderEvent permits OrderPlaced, ItemAdded {
        String eventId();

        String orderId();
    }

    record OrderPlaced(String eventId, String orderId) implements OrderEvent {
    }

    record ItemAdded(String eventId, String orderId, String item) implements OrderEvent {
    }

    record Pack(String orderId, String item) {
    }

    record Expire(String orderId) {
    }

    record Order(String orderId, List<String> items) {
        Order with(String item) {
            List<String> added = new ArrayList<>(items);
            added.add(item);
            return new Order(orderId, List.copyOf(added));
        }
    }

    private volatile boolean poisonFails = false;
    private volatile boolean aFails = false;
    private volatile boolean goingLiveFails = false;
    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-01-01T00:00:00Z"));
    private final InMemoryEventStore eventStore = new InMemoryEventStore();
    private final CloudEventConverter<OrderEvent> converter = new JacksonCloudEventConverter.Builder<OrderEvent>(new ObjectMapper(), URI.create("urn:orders"))
            .idMapper(OrderEvent::eventId).build();
    private final AtomicInteger eventIds = new AtomicInteger();
    private final InMemorySagaStateStore<Order> store = new InMemorySagaStateStore<>();
    private final CountDownLatch stalledIsReplaying = new CountDownLatch(1);
    private final CountDownLatch stalledMayReturn = new CountDownLatch(1);
    private final CountDownLatch healthyReplayed = new CountDownLatch(1);
    private final CountDownLatch timedExpired = new CountDownLatch(1);
    private final CountDownLatch recordedLive = new CountDownLatch(1);
    private final InMemorySubscriptionModel subscriptionModel = new InMemorySubscriptionModel();
    private SagaSubscription sagaSubscription;

    @AfterEach
    void releaseTheStalledCommandAndClose() {
        stalledMayReturn.countDown();
        if (sagaSubscription != null) {
            sagaSubscription.close();
        }
        subscriptionModel.shutdown();
    }

    @Test
    void the_release_of_another_instance_waits_and_goes_on_once_the_stalled_command_returns() throws InterruptedException {
        SagaExecution<OrderEvent, Order, Object> seeding = seedingExecution();
        releaseStoppedOnA(seeding, STALLED);
        releaseStoppedOnA(seeding, HEALTHY);

        runWithTheStalledReplayHeld();
        assertThat(stalledIsReplaying.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("the poller is replaying 'a' of " + STALLED).isTrue();
        boolean replayedWhileStalled = healthyReplayed.await(HELD.toMillis(), TimeUnit.MILLISECONDS);
        stalledMayReturn.countDown();

        assertThat(replayedWhileStalled).as("the release of " + HEALTHY + " waits while " + STALLED + " stalls").isFalse();
        assertThat(healthyReplayed.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("the release of " + HEALTHY + " goes on once the command returns").isTrue();
    }

    @Test
    void a_failed_write_recording_that_the_saga_went_live_is_tried_again() throws InterruptedException {
        // Recorded before the instance exists, so the saga is still before its start point when the runner opens it
        store.activate("orders");
        releaseStoppedOnA(seedingExecution(), STALLED);
        CatchUpModel catchUp = new CatchUpModel();
        goingLiveFails = true;

        runWithTheStalledReplayHeld(catchUp, storeThatRecordsGoingLive(), CONFIG.applyHistoryWithoutEffects());
        catchUp.readTheHistory();
        assertThat(stalledIsReplaying.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("the poller is replaying 'a' of " + STALLED).isTrue();
        goingLiveFails = false;

        assertThat(recordedLive.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("the saga recorded that it went live").isTrue();
    }

    @Test
    void a_timer_of_another_instance_that_becomes_due_fires() throws InterruptedException {
        SagaExecution<OrderEvent, Order, Object> seeding = seedingExecution();
        releaseStoppedOnA(seeding, STALLED);

        runWithTheStalledReplayHeld();
        assertThat(stalledIsReplaying.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("the poller is replaying 'a' of " + STALLED).isTrue();
        now.set(Instant.now());
        seeding.onCloudEvent(append(new OrderPlaced(nextEventId(), TIMED)));

        assertThat(timedExpired.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("the timer of " + TIMED + " fired").isTrue();
    }

    private Saga<OrderEvent, Order, Object> saga() {
        return Saga.<OrderEvent, Order, Object>builder(null)
                .correlateAll(OrderEvent::orderId)
                .startsOn(OrderPlaced.class)
                .evolve(OrderPlaced.class, (state, e) -> new Order(e.orderId(), List.of()))
                .evolve(ItemAdded.class, (state, e) -> state.with(e.item()))
                .react(OrderPlaced.class, (state, e) -> e.orderId().equals(TIMED)
                        ? List.<SagaEffect<Object>>of(SagaEffect.startTimeout(TIMER, Duration.ofMillis(1)))
                        : List.of())
                .react(ItemAdded.class, (state, e) -> {
                    if (poisonFails && e.item().equals("poison") || aFails && e.item().equals("a")) {
                        throw new IllegalStateException("cannot pack " + e.item());
                    }
                    return List.of(SagaEffect.issue(new Pack(e.orderId(), e.item())));
                })
                .evolveOnTimeout(TIMER, (state, timeout) -> state)
                .reactOnTimeout(TIMER, (state, timeout) -> List.of(SagaEffect.issue(new Expire(timeout.sagaId()))))
                .build();
    }

    private SagaExecution<OrderEvent, Order, Object> seedingExecution() {
        return new SagaExecution<>("orders", saga(), store, command -> {
        }, converter, CONFIG, now::get);
    }

    private void runWithTheStalledReplayHeld() {
        runWithTheStalledReplayHeld(subscriptionModel, store, CONFIG);
    }

    // The runner reads the system clock, so every write the seeding execution made at its fixed clock is older than a poll interval
    private void runWithTheStalledReplayHeld(Subscribable model, SagaStateStore<Order> runnerStore, SagaRunnerConfig config) {
        sagaSubscription = SagaRunner.<OrderEvent, Object>agnostic(model, converter)
                .run("orders", saga(), runnerStore, command -> {
                    if (command.equals(new Pack(STALLED, "a"))) {
                        stalledIsReplaying.countDown();
                        awaitTheEndOfTheTest();
                    } else if (command.equals(new Pack(HEALTHY, "a"))) {
                        healthyReplayed.countDown();
                    } else if (command.equals(new Expire(TIMED))) {
                        timedExpired.countDown();
                    }
                }, null, config);
    }

    // The in-memory store with every capability it has, except that recording the saga live fails while goingLiveFails is set
    @SuppressWarnings("unchecked")
    private SagaStateStore<Order> storeThatRecordsGoingLive() {
        return (SagaStateStore<Order>) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SagaStateStore.class, SagaStateStoreQueries.class, SagaStateStoreActivations.class, SagaStateStoreSkippedInputs.class},
                (proxy, method, args) -> {
                    boolean goingLive = method.getName().equals("goLive");
                    if (goingLive && goingLiveFails) {
                        throw new IllegalStateException("cannot record the saga live");
                    }
                    Object result;
                    try {
                        result = method.invoke(store, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                    if (goingLive) {
                        recordedLive.countDown();
                    }
                    return result;
                });
    }

    // Held past every assertion's 2 second wait, and let go when the test ends
    private void awaitTheEndOfTheTest() {
        try {
            stalledMayReturn.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // Releasing and stopped on "a", which replays on the next poll once "a" no longer fails
    private void releaseStoppedOnA(SagaExecution<OrderEvent, Order, Object> execution, String orderId) {
        execution.onCloudEvent(append(new OrderPlaced(nextEventId(), orderId)));
        poisonFails = true;
        CloudEvent poison = append(new ItemAdded(nextEventId(), orderId, "poison"));
        catchThrowable(() -> execution.onCloudEvent(poison));
        now.set(now.get().plus(BUDGET));
        catchThrowable(() -> execution.onCloudEvent(poison));
        poisonFails = false;
        execution.onCloudEvent(append(new ItemAdded(nextEventId(), orderId, "a")));
        aFails = true;
        assertThat(execution.release(orderId)).isEqualTo(ReleaseResult.STILL_RELEASING);
        aFails = false;
    }

    private CloudEvent append(OrderEvent event) {
        eventStore.write(event.orderId(), converter.toCloudEvents(List.of(event)));
        return eventStore.read(event.orderId()).eventList().getLast();
    }

    private String nextEventId() {
        return "e" + eventIds.incrementAndGet();
    }

    // Delivers nothing, and says a catch-up started and read its history when told to
    private static final class CatchUpModel implements Subscribable, ReplayAwareSubscriptions {
        private final Object episode = new Object();
        private volatile CatchupListener listener;

        @Override
        public Subscription subscribe(String subscriptionId, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public boolean waitUntilStarted(Duration timeout) {
                    return true;
                }
            };
        }

        @Override
        public boolean isCatchingUp(String subscriptionId) {
            return false;
        }

        @Override
        public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
            this.listener = listener;
            return true;
        }

        void readTheHistory() {
            listener.catchupStarted(episode);
            listener.historyRead(episode);
        }
    }
}

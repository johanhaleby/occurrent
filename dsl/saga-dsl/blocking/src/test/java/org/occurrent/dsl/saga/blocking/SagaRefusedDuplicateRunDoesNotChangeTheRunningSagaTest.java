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
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.saga.Saga;
import org.occurrent.dsl.saga.SagaEffect;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.internal.SagaEnvelopes;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.Subscribable;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A second {@code run} with a subscription id that's already taken is refused, and the running saga keeps dispatching
 * commands for live events and none for the history it applies without effects.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class SagaRefusedDuplicateRunDoesNotChangeTheRunningSagaTest {

    private static final String SAGA_ID = "orders";
    private static final Duration WAIT = Duration.ofSeconds(2);
    private static final String STARTED = "catch-up started";
    private static final String READ = "history read";

    record OrderPlaced(String eventId, String orderId) {
    }

    private final CloudEventConverter<OrderPlaced> converter = new JacksonCloudEventConverter.Builder<OrderPlaced>(new ObjectMapper(), URI.create("urn:orders"))
            .idMapper(OrderPlaced::eventId).build();
    private final SagaStateStore<String> store = SagaStateStore.inMemory();
    private final BlockingQueue<String> issued = new LinkedBlockingQueue<>();
    private final CountDownLatch replaying = new CountDownLatch(1);
    private final CountDownLatch releaseReplay = new CountDownLatch(1);
    private final PushSubscriptionModel liveFeed = new PushSubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(liveFeed::accept);
    private final List<SagaSubscription> subscriptionsToClose = new ArrayList<>();
    private CatchupThenPushSubscriptionModel model;
    // The latch a replay waits for at each event of the history
    private volatile CountDownLatch replayGate = releaseReplay;

    @AfterEach
    void shutdown() {
        releaseReplay.countDown();
        subscriptionsToClose.forEach(SagaSubscription::close);
        if (model != null) {
            model.shutdown();
        }
    }

    @Test
    void a_saga_dispatches_for_a_live_event_and_not_for_its_history_after_its_catch_up() {
        // Given
        givenAHistoryAndACatchUpModel();
        SagaSubscription running = run(model);
        await(replaying);

        // When
        releaseReplay.countDown();
        assertThat(running.waitUntilStarted(WAIT)).as("the catch-up completed").isTrue();
        write("live");

        // Then
        assertDispatchesOnlyForTheLiveEvent(running);
    }

    @Test
    void a_duplicate_run_refused_during_the_catch_up_does_not_suppress_the_commands_of_the_running_saga() {
        // Given
        givenAHistoryAndACatchUpModel();
        SagaSubscription running = run(model);
        await(replaying);

        // When
        assertThatThrownBy(() -> run(model)).isInstanceOf(DuplicateSubscriptionIdException.class);
        releaseReplay.countDown();
        assertThat(running.waitUntilStarted(WAIT)).as("the catch-up completed").isTrue();
        write("live");

        // Then
        assertDispatchesOnlyForTheLiveEvent(running);
    }

    @Test
    void a_duplicate_run_racing_the_first_one_does_not_make_the_running_saga_dispatch_for_its_history() throws Exception {
        // Given the second run starts after the first one and before the first one subscribes
        givenAHistoryAndACatchUpModel();
        SecondRunOvertakes overtaken = new SecondRunOvertakes(model);
        FutureTask<SagaSubscription> first = new FutureTask<>(() -> run(overtaken));
        Thread firstRunner = new Thread(first, "first-saga-run");
        firstRunner.setDaemon(true);
        firstRunner.start();
        await(overtaken.firstSubscribing);

        // When
        assertThatThrownBy(() -> run(overtaken)).isInstanceOf(DuplicateSubscriptionIdException.class);
        SagaSubscription running = first.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        releaseReplay.countDown();
        assertThat(running.waitUntilStarted(WAIT)).as("the catch-up completed").isTrue();
        write("live");

        // Then
        assertDispatchesOnlyForTheLiveEvent(running);
    }

    @Test
    void a_duplicate_run_refused_during_the_catch_up_is_told_no_boundary_of_that_catch_up() {
        // Given
        givenAHistoryAndACatchUpModel();
        ToldListeners listeners = new ToldListeners(model);
        SagaSubscription running = run(listeners);
        await(replaying);

        // When
        assertThatThrownBy(() -> run(listeners)).isInstanceOf(DuplicateSubscriptionIdException.class);
        releaseReplay.countDown();
        assertThat(running.waitUntilStarted(WAIT)).as("the catch-up completed").isTrue();

        // Then
        assertThat(listeners.of(0).boundaries()).as("the boundaries told to the running saga").containsExactly(STARTED, READ);
        assertThat(listeners.of(1).boundaries()).as("the boundaries told to the refused run").isEmpty();
    }

    @Test
    void a_duplicate_run_refused_during_the_catch_up_is_told_no_boundary_of_a_later_run() {
        // Given
        givenAHistoryAndACatchUpModel();
        ToldListeners listeners = new ToldListeners(model);
        SagaSubscription running = run(listeners);
        await(replaying);
        assertThatThrownBy(() -> run(listeners)).isInstanceOf(DuplicateSubscriptionIdException.class);
        releaseReplay.countDown();
        assertThat(running.waitUntilStarted(WAIT)).as("the first catch-up completed").isTrue();

        // When
        model.cancelSubscription(SAGA_ID);
        assertThat(runAfresh(listeners).waitUntilStarted(WAIT)).as("the later catch-up completed").isTrue();

        // Then
        assertThat(listeners.of(1).boundaries()).as("the boundaries told to the refused run").isEmpty();
        assertThat(listeners.of(2).boundaries()).as("the boundaries told to the later run").containsExactly(STARTED, READ);
    }

    @Test
    void a_duplicate_run_racing_the_first_one_is_told_no_history_read_after_its_refusal() throws Exception {
        // Given the second run starts after the first one and before the first one subscribes
        givenAHistoryAndACatchUpModel();
        SecondRunOvertakes overtaken = new SecondRunOvertakes(model);
        ToldListeners listeners = new ToldListeners(overtaken);
        FutureTask<SagaSubscription> first = new FutureTask<>(() -> run(listeners));
        Thread firstRunner = new Thread(first, "first-saga-run");
        firstRunner.setDaemon(true);
        firstRunner.start();
        await(overtaken.firstSubscribing);

        // When
        assertThatThrownBy(() -> run(listeners)).isInstanceOf(DuplicateSubscriptionIdException.class);
        SagaSubscription running = first.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        releaseReplay.countDown();
        assertThat(running.waitUntilStarted(WAIT)).as("the catch-up completed").isTrue();

        // Then
        assertThat(listeners.of(0).boundaries()).as("the boundaries told to the running saga").containsExactly(STARTED, READ);
        assertThat(listeners.of(1).boundaries()).as("the boundaries told to the refused run").doesNotContain(READ);
    }

    @Test
    void a_cancelled_saga_is_told_no_boundary_of_the_catch_up_of_the_next_run() {
        // Given
        givenAHistoryAndACatchUpModel();
        releaseReplay.countDown();
        ToldListeners listeners = new ToldListeners(model);
        assertThat(run(listeners).waitUntilStarted(WAIT)).as("the first catch-up completed").isTrue();

        // When
        model.cancelSubscription(SAGA_ID);
        assertThat(runAfresh(listeners).waitUntilStarted(WAIT)).as("the next catch-up completed").isTrue();

        // Then
        assertThat(listeners.of(0).boundaries()).as("the boundaries told to the cancelled saga").containsExactly(STARTED, READ);
        assertThat(listeners.of(1).boundaries()).as("the boundaries told to the next run").containsExactly(STARTED, READ);
    }

    @Test
    void a_saga_cancelled_and_run_again_three_times_has_its_last_catch_up_told_to_one_listener() {
        // Given
        givenAHistoryAndACatchUpModel();
        releaseReplay.countDown();
        ToldListeners listeners = new ToldListeners(model);
        for (int cycle = 0; cycle < 3; cycle++) {
            assertThat(runAfresh(listeners).waitUntilStarted(WAIT)).as("catch-up %d completed", cycle).isTrue();
            model.cancelSubscription(SAGA_ID);
        }

        // When
        assertThat(runAfresh(listeners).waitUntilStarted(WAIT)).as("the last catch-up completed").isTrue();

        // Then
        Object lastCatchup = listeners.of(3).episodes().get(0);
        assertThat(listeners.toldTheStartOf(lastCatchup)).as("the listeners told the start of the last catch-up").containsExactly(listeners.of(3));
    }

    @Test
    void the_running_saga_is_still_told_the_catch_up_of_a_resume_after_a_duplicate_run_was_refused() {
        // Given a catch-up that a stop cuts short, so a resume runs it again
        givenAHistoryAndACatchUpModel();
        write("more history");
        ToldListeners listeners = new ToldListeners(model);
        run(listeners);
        await(replaying);
        assertThatThrownBy(() -> run(listeners)).isInstanceOf(DuplicateSubscriptionIdException.class);
        model.stop();
        releaseReplay.countDown();
        Awaitility.await().atMost(WAIT).until(() -> !model.isCatchingUp(SAGA_ID));

        // When
        model.start(false);
        assertThat(model.resumeSubscription(SAGA_ID).waitUntilStarted(WAIT)).as("the resumed catch-up completed").isTrue();

        // Then
        assertThat(listeners.of(0).episodes()).as("the catch-ups whose start the running saga was told").hasSize(2);
        Object resumedCatchup = listeners.of(0).episodes().get(1);
        assertThat(listeners.toldTheStartOf(resumedCatchup)).as("the listeners told the start of the resumed catch-up").containsExactly(listeners.of(0));
        assertThat(listeners.of(0).boundaries()).as("the boundaries told to the running saga").endsWith(STARTED, READ);
        assertThat(listeners.of(1).boundaries()).as("the boundaries told to the refused run").isEmpty();
    }

    @Test
    void a_catch_up_starting_after_a_duplicate_run_registered_and_before_it_was_refused_is_told_to_the_running_saga() {
        // Given a catch-up that is cut short and resumed, and then held, once the second run has registered
        givenAHistoryAndACatchUpModel();
        write("more history");
        CountDownLatch releaseResumed = new CountDownLatch(1);
        AtomicReference<ToldListeners> told = new AtomicReference<>();
        ToldListeners listeners = new ToldListeners(new AfterSecondRegistration(model, () -> {
            model.stop();
            releaseReplay.countDown();
            Awaitility.await().atMost(WAIT).until(() -> !model.isCatchingUp(SAGA_ID));
            replayGate = releaseResumed;
            model.start(false);
            model.resumeSubscription(SAGA_ID);
            Awaitility.await().atMost(WAIT).until(() -> told.get().of(0).episodes().size() == 2);
        }));
        told.set(listeners);
        SagaSubscription running = run(listeners);
        await(replaying);

        // When
        assertThatThrownBy(() -> run(listeners)).isInstanceOf(DuplicateSubscriptionIdException.class);
        assertThat(listeners.of(0).episodes()).as("the catch-ups started before the second run was refused").hasSize(2);
        assertThat(model.isCatchingUp(SAGA_ID)).as("the resumed catch-up is still held").isTrue();
        // and a later catch-up, after the refusal
        model.stop();
        releaseResumed.countDown();
        Awaitility.await().atMost(WAIT).until(() -> !model.isCatchingUp(SAGA_ID));
        model.start(false);
        assertThat(model.resumeSubscription(SAGA_ID).waitUntilStarted(WAIT)).as("the later catch-up completed").isTrue();
        write("live");

        // Then
        assertThat(listeners.of(0).episodes()).as("the catch-ups whose start the running saga was told").hasSize(3).doesNotHaveDuplicates();
        assertThat(listeners.of(0).boundaries()).as("the boundaries told to the running saga").containsExactly(STARTED, STARTED, STARTED, READ);
        // The catch-up held during its refusal may have told the second run its start, the one after the refusal tells it nothing
        assertThat(listeners.of(1).episodes()).as("the catch-ups whose start the refused run was told").doesNotContain(listeners.of(0).episodes().get(2));
        assertThat(listeners.of(1).boundaries()).as("the boundaries told to the refused run").doesNotContain(READ);
        assertDispatchesOnlyForTheLiveEvent(running);
    }

    @Test
    void a_run_whose_filter_throws_leaves_no_start_point_waiting_for_a_later_catch_up() {
        // Given a converter that fails to name the event type, which the subscription filter is built from, twice
        givenAHistoryAndACatchUpModel();
        releaseReplay.countDown();
        AtomicInteger failures = new AtomicInteger();
        CloudEventConverter<OrderPlaced> failingTwice = new CloudEventConverter<>() {
            @Override
            public CloudEvent toCloudEvent(OrderPlaced domainEvent) {
                return converter.toCloudEvent(domainEvent);
            }

            @Override
            public OrderPlaced toDomainEvent(CloudEvent cloudEvent) {
                return converter.toDomainEvent(cloudEvent);
            }

            @Override
            public String getCloudEventType(Class<? extends OrderPlaced> type) {
                if (failures.get() < 2) {
                    failures.incrementAndGet();
                    throw new IllegalStateException("no type");
                }
                return converter.getCloudEventType(type);
            }
        };
        ToldListeners listeners = new ToldListeners(model);
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThatThrownBy(() -> run(listeners, store, failingTwice)).hasMessage("no type");
        }

        // When
        SagaSubscription running = run(listeners, store, failingTwice);
        assertThat(running.waitUntilStarted(WAIT)).as("the catch-up completed").isTrue();
        write("live");

        // Then
        assertThat(failures).as("the runs that failed on the filter").hasValue(2);
        assertThat(listeners.registrations()).as("the start points registered, by the third run only").isEqualTo(1);
        assertThat(listeners.of(0).boundaries()).as("the boundaries told to the third run").containsExactly(STARTED, READ);
        assertDispatchesOnlyForTheLiveEvent(running);
    }

    private void assertDispatchesOnlyForTheLiveEvent(SagaSubscription running) {
        assertThat(SagaEnvelopes.of(store, null).find("live")).as("the running saga applied the live event").isPresent();
        assertThat(nextCommand()).as("the first command of the running saga").isEqualTo("pack live");
        assertThat(issued).as("further commands").isEmpty();
    }

    // Holds the replay at the first event of the history until the test releases it
    private void givenAHistoryAndACatchUpModel() {
        liveFeed.liveFeedReady();
        write("history");
        PositionOrderedReader gatedReplay = new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return eventStore.readInPositionOrder(filter, range).peek(event -> {
                    replaying.countDown();
                    SagaRefusedDuplicateRunDoesNotChangeTheRunningSagaTest.await(replayGate);
                });
            }

            @Override
            public long currentPosition() {
                return eventStore.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return eventStore.writesPosition();
            }
        };
        model = new CatchupThenPushSubscriptionModel(gatedReplay, liveFeed, null);
    }

    // Returns without waiting for the catch-up, which the test holds
    private SagaSubscription run(Subscribable subscriptionModel) {
        return run(subscriptionModel, store);
    }

    // A store of its own, so the run starts before its start point, whatever the run before it recorded
    private SagaSubscription runAfresh(Subscribable subscriptionModel) {
        return run(subscriptionModel, SagaStateStore.inMemory());
    }

    private SagaSubscription run(Subscribable subscriptionModel, SagaStateStore<String> store) {
        return run(subscriptionModel, store, converter);
    }

    private SagaSubscription run(Subscribable subscriptionModel, SagaStateStore<String> store, CloudEventConverter<OrderPlaced> converter) {
        Saga<OrderPlaced, String, String> saga = Saga.<OrderPlaced, String, String>builder(null)
                .correlateAll(OrderPlaced::orderId)
                .startsOn(OrderPlaced.class)
                .evolve(OrderPlaced.class, (state, e) -> e.orderId())
                .react(OrderPlaced.class, (state, e) -> List.of(SagaEffect.issue("pack " + e.orderId())))
                .build();
        SagaSubscription subscription = SagaRunner.<OrderPlaced, String>agnostic(subscriptionModel, converter)
                .run(SAGA_ID, saga, store, issued::add, null, SagaRunnerConfig.defaults().applyHistoryWithoutEffects(), () -> true, false);
        subscriptionsToClose.add(subscription);
        return subscription;
    }

    private void write(String orderId) {
        eventStore.write(orderId, converter.toCloudEvents(List.of(new OrderPlaced(orderId, orderId))));
    }

    private String nextCommand() {
        try {
            return issued.poll(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("the latch was released").isTrue();
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    // Holds the first subscribe until the second run is subscribing, and the second until the first has subscribed
    private static final class SecondRunOvertakes implements Subscribable, ReplayAwareSubscriptions {
        private final CatchupThenPushSubscriptionModel delegate;
        private final CountDownLatch firstSubscribing = new CountDownLatch(1);
        private final CountDownLatch secondSubscribing = new CountDownLatch(1);
        private final CountDownLatch firstSubscribed = new CountDownLatch(1);
        private final AtomicInteger subscribes = new AtomicInteger();

        private SecondRunOvertakes(CatchupThenPushSubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription subscribe(String subscriptionId, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            if (subscribes.incrementAndGet() > 1) {
                secondSubscribing.countDown();
                SagaRefusedDuplicateRunDoesNotChangeTheRunningSagaTest.await(firstSubscribed);
                return delegate.subscribe(subscriptionId, filter, startAt, action);
            }
            firstSubscribing.countDown();
            SagaRefusedDuplicateRunDoesNotChangeTheRunningSagaTest.await(secondSubscribing);
            try {
                return delegate.subscribe(subscriptionId, filter, startAt, action);
            } finally {
                firstSubscribed.countDown();
            }
        }

        @Override
        public boolean isCatchingUp(String subscriptionId) {
            return delegate.isCatchingUp(subscriptionId);
        }

        @Override
        public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
            return delegate.listenForCatchup(subscriptionId, listener);
        }

        @Override
        public void stopListeningForCatchup(String subscriptionId, CatchupListener listener) {
            delegate.stopListeningForCatchup(subscriptionId, listener);
        }
    }

    // Runs an action once the second run has registered its listener and before that run subscribes
    private static final class AfterSecondRegistration implements Subscribable, ReplayAwareSubscriptions {
        private final CatchupThenPushSubscriptionModel delegate;
        private final Runnable action;
        private final AtomicInteger registrations = new AtomicInteger();

        private AfterSecondRegistration(CatchupThenPushSubscriptionModel delegate, Runnable action) {
            this.delegate = delegate;
            this.action = action;
        }

        @Override
        public Subscription subscribe(String subscriptionId, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> consumer) {
            return delegate.subscribe(subscriptionId, filter, startAt, consumer);
        }

        @Override
        public boolean isCatchingUp(String subscriptionId) {
            return delegate.isCatchingUp(subscriptionId);
        }

        @Override
        public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
            boolean listening = delegate.listenForCatchup(subscriptionId, listener);
            if (registrations.incrementAndGet() == 2) {
                action.run();
            }
            return listening;
        }

        @Override
        public void stopListeningForCatchup(String subscriptionId, CatchupListener listener) {
            delegate.stopListeningForCatchup(subscriptionId, listener);
        }
    }

    // Puts a recording listener in front of each one a run registers, in the order the runs register them
    private static final class ToldListeners implements Subscribable, ReplayAwareSubscriptions {
        private final Subscribable subscribable;
        private final ReplayAwareSubscriptions replayAware;
        private final List<Told> registered = new CopyOnWriteArrayList<>();

        private <T extends Subscribable & ReplayAwareSubscriptions> ToldListeners(T delegate) {
            this.subscribable = delegate;
            this.replayAware = delegate;
        }

        Told of(int registration) {
            return registered.get(registration);
        }

        int registrations() {
            return registered.size();
        }

        List<Told> toldTheStartOf(Object episode) {
            return registered.stream().filter(told -> told.episodes().contains(episode)).toList();
        }

        @Override
        public Subscription subscribe(String subscriptionId, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return subscribable.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public boolean isCatchingUp(String subscriptionId) {
            return replayAware.isCatchingUp(subscriptionId);
        }

        @Override
        public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
            Told told = new Told(listener);
            registered.add(told);
            return replayAware.listenForCatchup(subscriptionId, told);
        }

        @Override
        public void stopListeningForCatchup(String subscriptionId, CatchupListener listener) {
            registered.stream().filter(told -> told.listener == listener).forEach(told -> replayAware.stopListeningForCatchup(subscriptionId, told));
        }
    }

    private static final class Told implements CatchupListener {
        private final CatchupListener listener;
        private final List<String> boundaries = new CopyOnWriteArrayList<>();
        private final List<Object> episodes = new CopyOnWriteArrayList<>();

        private Told(CatchupListener listener) {
            this.listener = listener;
        }

        List<String> boundaries() {
            return boundaries;
        }

        List<Object> episodes() {
            return episodes;
        }

        @Override
        public void catchupStarted(Object episode) {
            boundaries.add(STARTED);
            episodes.add(episode);
            listener.catchupStarted(episode);
        }

        @Override
        public void historyRead(Object episode) {
            boundaries.add(READ);
            listener.historyRead(episode);
        }

        @Override
        public void alreadyDeliveredByReplay(CloudEvent event) {
            listener.alreadyDeliveredByReplay(event);
        }
    }
}

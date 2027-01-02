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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.dsl.saga.Saga;
import org.occurrent.dsl.saga.SagaEffect;
import org.occurrent.dsl.saga.SagaStateStore;
import org.occurrent.dsl.saga.SagaStateStoreActivations;
import org.occurrent.dsl.saga.SagaStateStoreQueries;
import org.occurrent.dsl.saga.SagaStateStoreSkippedInputs;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.ReplayAwareSubscriptions;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscribable;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.competingconsumers.CompetingConsumerSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.cloudevents.OccurrentCloudEventExtension.occurrent;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A saga that applies its history without effects is live once the state store records it live, which happens on its
 * timer thread after its first catch-up has read the history. Until then every event it reads applies without effects,
 * so its writers have to stay stopped, and {@link SagaSubscription#isLive()} is how a caller tells when that ends.
 */
@DisplayName("SagaSubscriptionLive")
@DisplayNameGeneration(ReplaceUnderscores.class)
class SagaSubscriptionLiveTest {

    private static final String SAGA_ID = "rebuilt-orders";
    private static final Duration WAIT = Duration.ofSeconds(2);
    private static final SagaRunnerConfig CONFIG = SagaRunnerConfig.defaults().withTimerPollInterval(Duration.ofMillis(50)).applyHistoryWithoutEffects();

    record OrderPlaced(String eventId, String orderId) {
    }

    private final CloudEventConverter<OrderPlaced> converter = new JacksonCloudEventConverter.Builder<OrderPlaced>(new ObjectMapper(), URI.create("urn:orders"))
            .idMapper(OrderPlaced::eventId).build();
    private final SagaStateStore<String> store = SagaStateStore.inMemory();
    private final List<SagaSubscription> subscriptionsToClose = new ArrayList<>();
    private final List<Runnable> modelsToShutDown = new ArrayList<>();
    private final CountDownLatch firstGoLiveReached = new CountDownLatch(1);
    private final CountDownLatch firstProcessDown = new CountDownLatch(1);
    private final CountDownLatch restartedGoLiveReached = new CountDownLatch(1);
    private final CountDownLatch restartedGoLiveMayLand = new CountDownLatch(1);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private final Logger startPointLog = (Logger) LoggerFactory.getLogger(SagaStartPoint.class);

    @BeforeEach
    void captureStartPointLog() {
        appender.start();
        startPointLog.addAppender(appender);
    }

    @AfterEach
    void shutdown() {
        firstProcessDown.countDown();
        restartedGoLiveMayLand.countDown();
        subscriptionsToClose.forEach(SagaSubscription::close);
        modelsToShutDown.forEach(Runnable::run);
        startPointLog.detachAppender(appender);
        appender.stop();
    }

    @Nested
    @DisplayName("when the saga restarts after a crash before the state store recorded it live")
    class When_the_saga_restarts_after_a_crash_before_the_state_store_recorded_it_live {

        @Test
        void is_not_live_while_its_own_write_recording_it_live_is_on_its_way() throws InterruptedException {
            // Given
            SagaSubscription restarted = restartAfterACrashBeforeGoingLive();

            // When
            boolean live = restarted.isLive();

            // Then
            assertThat(live).isFalse();
        }

        @Test
        void is_live_once_its_own_write_recording_it_live_has_landed() throws InterruptedException {
            // Given
            SagaSubscription restarted = restartAfterACrashBeforeGoingLive();

            // When
            restartedGoLiveMayLand.countDown();

            // Then
            assertThat(restarted.awaitLive(WAIT)).isTrue();
        }

        @Test
        void warns_that_its_catch_up_applies_the_events_without_effects() throws InterruptedException {
            // When
            restartAfterACrashBeforeGoingLive();

            // Then
            assertThat(warnings()).anySatisfy(warning -> assertThat(warning).contains("'" + SAGA_ID + "'", "without effects", "isLive()"));
        }
    }

    @Nested
    @DisplayName("when the saga starts on an empty state store")
    class When_the_saga_starts_on_an_empty_state_store {

        @Test
        void is_not_live_before_its_first_catch_up_has_read_the_history() {
            // Given
            SagaSubscription subscription = start(new ManualCatchUpModel(), store, CONFIG);

            // When
            boolean live = subscription.isLive();

            // Then
            assertThat(live).isFalse();
        }

        @Test
        void is_live_once_its_first_catch_up_has_read_the_history() throws InterruptedException {
            // Given
            ManualCatchUpModel model = new ManualCatchUpModel();
            SagaSubscription subscription = start(model, store, CONFIG);

            // When
            model.replayHistory(cloudEvent(new OrderPlaced("e1", "old")));

            // Then
            assertThat(subscription.awaitLive(WAIT)).isTrue();
        }

        @Test
        void does_not_warn() {
            // When
            start(new ManualCatchUpModel(), store, CONFIG);

            // Then
            assertThat(warnings()).isEmpty();
        }
    }

    @Nested
    @DisplayName("when every event is live")
    class When_every_event_is_live {

        @Test
        void is_live_at_once_when_the_saga_applies_its_history_with_effects() {
            // Given
            SagaSubscription subscription = start(new ManualCatchUpModel(), store, SagaRunnerConfig.defaults().withTimerPollInterval(Duration.ofMillis(50)));

            // When
            boolean live = subscription.isLive();

            // Then
            assertThat(live).isTrue();
        }

        @Test
        void is_live_at_once_when_the_subscription_model_does_not_say_when_its_catch_ups_begin_and_end() {
            // Given
            SagaSubscription subscription = start(new ManualCatchUpModel()::subscribe, store, CONFIG);

            // When
            boolean live = subscription.isLive();

            // Then
            assertThat(live).isTrue();
        }
    }

    @Nested
    @DisplayName("when the saga starts at now over a stream catch-up subscription model")
    class When_the_saga_starts_at_now_over_a_stream_catch_up_subscription_model {

        @Test
        void is_live_without_any_event_written() throws InterruptedException {
            // Given
            StreamCatchupSubscriptionModel model = streamCatchupModel();

            // When
            SagaSubscription subscription = start(model, store, StartAt.now(), CONFIG);

            // Then
            boolean liveWithinTheWait = subscription.awaitLive(WAIT);
            assertAll(
                    () -> assertThat(liveWithinTheWait).as("awaitLive(%s)", WAIT).isTrue(),
                    () -> assertThat(subscription.isLive()).as("isLive()").isTrue()
            );
        }
    }

    @Nested
    @DisplayName("when the saga starts at now over a competing consumer model that wraps a stream catch-up model")
    class When_the_saga_starts_at_now_over_a_competing_consumer_model_that_wraps_a_stream_catch_up_model {

        @Test
        void is_live_without_any_event_written_when_this_node_has_the_lease_at_once() throws InterruptedException {
            // Given
            SwitchableLease lease = new SwitchableLease();
            lease.grant();
            CompetingConsumerSubscriptionModel model = competingConsumersOverAStreamCatchupModel(lease);

            // When
            SagaSubscription subscription = start(model, store, StartAt.now(), CONFIG);

            // Then
            boolean liveWithinTheWait = subscription.awaitLive(WAIT);
            assertAll(
                    () -> assertThat(liveWithinTheWait).as("awaitLive(%s)", WAIT).isTrue(),
                    () -> assertThat(subscription.isLive()).as("isLive()").isTrue()
            );
        }

        @Test
        void is_live_without_any_event_written_once_this_node_gets_the_lease_later() throws InterruptedException {
            // Given
            SwitchableLease lease = new SwitchableLease();
            CompetingConsumerSubscriptionModel model = competingConsumersOverAStreamCatchupModel(lease);
            SagaSubscription subscription = start(model, store, StartAt.now(), CONFIG);
            boolean liveBeforeTheLease = subscription.isLive();

            // When
            lease.grant();

            // Then
            boolean liveWithinTheWait = subscription.awaitLive(WAIT);
            assertAll(
                    () -> assertThat(liveBeforeTheLease).as("isLive() before this node has the lease").isFalse(),
                    () -> assertThat(liveWithinTheWait).as("awaitLive(%s)", WAIT).isTrue()
            );
        }
    }

    @Nested
    @DisplayName("when the state store cannot be asked whether it holds instances")
    class When_the_state_store_cannot_be_asked_whether_it_holds_instances {

        @Test
        void starts_the_saga() {
            // When
            Throwable thrown = catchThrowable(() -> start(new ManualCatchUpModel(), storeWhoseFindByStatusThrows(), CONFIG));

            // Then
            assertThat(thrown).isNull();
        }

        @Test
        void warns_that_it_could_not_check() {
            // When
            start(new ManualCatchUpModel(), storeWhoseFindByStatusThrows(), CONFIG);

            // Then
            assertThat(warnings()).anySatisfy(warning -> assertThat(warning).contains("'" + SAGA_ID + "'", "could not check whether"));
        }
    }

    @Nested
    @DisplayName("when a saga paused in the middle of its history is resumed at now")
    class When_a_saga_paused_in_the_middle_of_its_history_is_resumed_at_now {
        private final InMemoryCheckpointStorage checkpoints = new InMemoryCheckpointStorage();
        private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
        private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory);
        private final StreamCatchupSubscriptionModel model = new StreamCatchupSubscriptionModel(new CheckpointAwareInMemoryModel(inMemory), eventStore,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(checkpoints)));
        private final List<String> commands = new CopyOnWriteArrayList<>();
        private final CountDownLatch readingHistory = new CountDownLatch(1);
        private final CountDownLatch historyMayGoOn = new CountDownLatch(1);

        @BeforeEach
        void write_the_history() {
            modelsToShutDown.add(model::shutdown);
            modelsToShutDown.add(inMemory::shutdown);
            write("old1");
            write("old2");
        }

        @Test
        void dispatches_the_command_of_a_live_event_when_the_subscribe_started_the_history_read() throws InterruptedException {
            // Given
            SagaSubscription subscription = startWithoutWaiting(StartAtTime.beginningOfTime());
            pauseInTheMiddleOfTheHistory();

            // When
            model.resumeSubscription(SAGA_ID, StartAt.now());
            write("new");

            // Then
            assertLiveWithOnlyTheCommandOfTheNewEvent(subscription);
        }

        @Test
        void dispatches_the_command_of_a_live_event_when_a_resume_started_the_history_read() throws InterruptedException {
            // Given
            model.stop();
            SagaSubscription subscription = startWithoutWaiting(StartAt.subscriptionModelDefault());
            checkpoints.save(SAGA_ID, GlobalCheckpoint.of(0));
            model.resumeSubscription(SAGA_ID);
            pauseInTheMiddleOfTheHistory();

            // When
            model.resumeSubscription(SAGA_ID, StartAt.now());
            write("new");

            // Then
            assertLiveWithOnlyTheCommandOfTheNewEvent(subscription);
        }

        @Test
        void is_live_without_any_event_written_after_the_resume() throws InterruptedException {
            // Given
            SagaSubscription subscription = startWithoutWaiting(StartAtTime.beginningOfTime());
            pauseInTheMiddleOfTheHistory();
            boolean liveBeforeTheResume = subscription.isLive();

            // When
            model.resumeSubscription(SAGA_ID, StartAt.now());

            // Then
            boolean liveWithinTheWait = subscription.awaitLive(WAIT);
            assertAll(
                    () -> assertThat(liveBeforeTheResume).as("isLive() before the resume").isFalse(),
                    () -> assertThat(liveWithinTheWait).as("awaitLive(%s)", WAIT).isTrue()
            );
        }

        private void assertLiveWithOnlyTheCommandOfTheNewEvent(SagaSubscription subscription) throws InterruptedException {
            boolean liveWithinTheWait = subscription.awaitLive(WAIT);
            assertAll(
                    () -> await().atMost(WAIT).untilAsserted(() -> assertThat(commands).as("commands dispatched").containsExactly("placed new")),
                    () -> assertThat(liveWithinTheWait).as("awaitLive(%s)", WAIT).isTrue()
            );
        }

        private SagaSubscription startWithoutWaiting(StartAt startAt) {
            SagaSubscription subscription = SagaRunner.<OrderPlaced, String>agnostic(model, converter)
                    .run(SAGA_ID, sagaHeldInItsHistory(), store, commands::add, startAt, CONFIG, () -> true, false);
            subscriptionsToClose.add(subscription);
            return subscription;
        }

        // The pause returns once it has held the replay, after it has waited a second for the event being applied
        private void pauseInTheMiddleOfTheHistory() throws InterruptedException {
            awaitControl(readingHistory, "the saga reached its history");
            model.pauseSubscription(SAGA_ID);
            historyMayGoOn.countDown();
        }

        private Saga<OrderPlaced, String, String> sagaHeldInItsHistory() {
            return Saga.<OrderPlaced, String, String>builder(null)
                    .correlateAll(OrderPlaced::orderId)
                    .startsOn(OrderPlaced.class)
                    .evolve(OrderPlaced.class, (state, e) -> {
                        readingHistory.countDown();
                        try {
                            if (!historyMayGoOn.await(5, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("control failed: the history was never let go on");
                            }
                        } catch (InterruptedException interrupted) {
                            throw new IllegalStateException(interrupted);
                        }
                        return e.orderId();
                    })
                    .react(OrderPlaced.class, (state, e) -> List.of(SagaEffect.issue("placed " + e.orderId())))
                    .build();
        }

        private void write(String orderId) {
            eventStore.write(orderId, List.of(converter.toCloudEvent(new OrderPlaced("event-" + orderId, orderId))));
        }
    }

    @Nested
    @DisplayName("when another node records the saga live")
    class When_another_node_records_the_saga_live {

        @Test
        void a_node_that_waits_for_the_lease_is_live_too() throws InterruptedException {
            // Given
            SagaSubscription standby = start(competingConsumersOverAStreamCatchupModel(new SwitchableLease()), store, StartAt.now(), CONFIG);
            boolean liveBefore = standby.isLive();

            // When
            ((SagaStateStoreActivations) store).goLive(SAGA_ID);

            // Then
            boolean liveWithinTheWait = standby.awaitLive(WAIT);
            assertAll(
                    () -> assertThat(liveBefore).as("isLive() before the other node recorded it").isFalse(),
                    () -> assertThat(liveWithinTheWait).as("awaitLive(%s)", WAIT).isTrue(),
                    () -> assertThat(standby.isLive()).as("isLive()").isTrue()
            );
        }

        @Test
        void a_node_that_waits_for_the_lease_is_live_once_a_state_store_that_failed_answers_again() throws InterruptedException {
            // Given
            AtomicInteger failuresLeft = new AtomicInteger();
            CountDownLatch failed = new CountDownLatch(2);
            SagaSubscription standby = start(competingConsumersOverAStreamCatchupModel(new SwitchableLease()), storeWhoseActivateFails(failuresLeft, failed), StartAt.now(), CONFIG);

            // When
            failuresLeft.set(2);
            boolean twoPollsFailed = failed.await(WAIT.toMillis(), TimeUnit.MILLISECONDS);
            ((SagaStateStoreActivations) store).goLive(SAGA_ID);

            // Then
            boolean liveWithinTheWait = standby.awaitLive(WAIT);
            assertAll(
                    () -> assertThat(twoPollsFailed).as("whether two polls asked the store and failed").isTrue(),
                    () -> assertThat(liveWithinTheWait).as("awaitLive(%s)", WAIT).isTrue()
            );
        }
    }

    // A first run reads its history and dies before its write recording it live reaches the store, and the restarted
    // run reads the history again and holds its own write until restartedGoLiveMayLand opens
    private SagaSubscription restartAfterACrashBeforeGoingLive() throws InterruptedException {
        ManualCatchUpModel firstProcess = new ManualCatchUpModel();
        start(firstProcess, storeWhoseGoLiveWaits(firstGoLiveReached, firstProcessDown), CONFIG);
        firstProcess.replayHistory(cloudEvent(new OrderPlaced("e1", "old")));
        awaitControl(firstGoLiveReached, "the first run reached the write that records it live");
        // So a warning can only come from the restart
        appender.list.clear();

        ManualCatchUpModel restartedProcess = new ManualCatchUpModel();
        SagaSubscription restarted = start(restartedProcess, storeWhoseGoLiveWaits(restartedGoLiveReached, restartedGoLiveMayLand), CONFIG);
        restartedProcess.replayHistory(cloudEvent(new OrderPlaced("e1", "old")));
        awaitControl(restartedGoLiveReached, "the restarted run reached the write that records it live");
        return restarted;
    }

    private SagaSubscription start(Subscribable model, SagaStateStore<String> stateStore, SagaRunnerConfig config) {
        return start(model, stateStore, null, config);
    }

    private SagaSubscription start(Subscribable model, SagaStateStore<String> stateStore, StartAt startAt, SagaRunnerConfig config) {
        SagaSubscription subscription = SagaRunner.<OrderPlaced, String>agnostic(model, converter).run(SAGA_ID, saga(), stateStore, command -> {
        }, startAt, config);
        subscriptionsToClose.add(subscription);
        return subscription;
    }

    private CompetingConsumerSubscriptionModel competingConsumersOverAStreamCatchupModel(CompetingConsumerStrategy lease) {
        CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(streamCatchupModel(), lease);
        modelsToShutDown.addFirst(model::shutdown);
        return model;
    }

    private StreamCatchupSubscriptionModel streamCatchupModel() {
        InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
        InMemoryEventStore eventStore = new InMemoryEventStore(inMemory);
        StreamCatchupSubscriptionModel model = new StreamCatchupSubscriptionModel(new CheckpointAwareInMemoryModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
        modelsToShutDown.add(model::shutdown);
        modelsToShutDown.add(inMemory::shutdown);
        return model;
    }

    @SuppressWarnings("unchecked")
    private SagaStateStore<String> storeWhoseFindByStatusThrows() {
        return (SagaStateStore<String>) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SagaStateStore.class, SagaStateStoreQueries.class, SagaStateStoreActivations.class, SagaStateStoreSkippedInputs.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("findByStatus")) {
                        throw new IllegalStateException("findByStatus is unavailable");
                    }
                    try {
                        return method.invoke(store, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @SuppressWarnings("unchecked")
    private SagaStateStore<String> storeWhoseActivateFails(AtomicInteger failuresLeft, CountDownLatch failed) {
        return (SagaStateStore<String>) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SagaStateStore.class, SagaStateStoreQueries.class, SagaStateStoreActivations.class, SagaStateStoreSkippedInputs.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("activate") && failuresLeft.getAndUpdate(left -> Math.max(0, left - 1)) > 0) {
                        failed.countDown();
                        throw new IllegalStateException("activate is unavailable");
                    }
                    try {
                        return method.invoke(store, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private static void awaitControl(CountDownLatch latch, String control) throws InterruptedException {
        if (!latch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new IllegalStateException("control failed: " + control);
        }
    }

    private List<String> warnings() {
        return appender.list.stream().filter(event -> event.getLevel() == Level.WARN).map(ILoggingEvent::getFormattedMessage).toList();
    }

    private static Saga<OrderPlaced, String, String> saga() {
        return Saga.<OrderPlaced, String, String>builder(null)
                .correlateAll(OrderPlaced::orderId)
                .startsOn(OrderPlaced.class)
                .evolve(OrderPlaced.class, (state, e) -> e.orderId())
                .react(OrderPlaced.class, (state, e) -> List.of(SagaEffect.issue("placed " + e.orderId())))
                .build();
    }

    // As the event store hands it out, so the runner can recognise a redelivery of it
    private CloudEvent cloudEvent(OrderPlaced event) {
        return CloudEventBuilder.from(converter.toCloudEvent(event)).withExtension(occurrent(event.orderId(), 1)).build();
    }

    // The shared store, whose goLive opens reached and then holds the write until mayLand opens
    @SuppressWarnings("unchecked")
    private SagaStateStore<String> storeWhoseGoLiveWaits(CountDownLatch reached, CountDownLatch mayLand) {
        return (SagaStateStore<String>) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SagaStateStore.class, SagaStateStoreQueries.class, SagaStateStoreActivations.class, SagaStateStoreSkippedInputs.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("goLive")) {
                        reached.countDown();
                        if (!mayLand.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                            throw new IllegalStateException("the process is down, so the write never reached the store");
                        }
                    }
                    try {
                        return method.invoke(store, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    // The in-memory model has no global checkpoint, which a catch-up wrapper requires of the model it wraps
    private record CheckpointAwareInMemoryModel(InMemorySubscriptionModel delegate) implements CheckpointAwareSubscriptionModel, RepositionableSubscriptions {
        @Override
        public Subscription subscribe(String subscriptionId, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public Subscription subscribePaused(String subscriptionId, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribePaused(subscriptionId, filter, startAt, action);
        }

        @Override
        public Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        // The in-memory model delivers what is written from now on, whatever position it is given
        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }
    }

    // Held by another node until grant() gives the lease to this one
    private static final class SwitchableLease implements CompetingConsumerStrategy {
        private final List<CompetingConsumerListener> listeners = new CopyOnWriteArrayList<>();
        private volatile boolean granted;
        private volatile String subscriberId;

        void grant() {
            granted = true;
            listeners.forEach(listener -> listener.onConsumeGranted(SAGA_ID, subscriberId));
        }

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            this.subscriberId = subscriberId;
            return granted;
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
        }

        @Override
        public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
        }

        @Override
        public boolean hasLock(String subscriptionId, String subscriberId) {
            return granted;
        }

        @Override
        public void addListener(CompetingConsumerListener listener) {
            listeners.add(listener);
        }

        @Override
        public void removeListener(CompetingConsumerListener listener) {
            listeners.remove(listener);
        }
    }

    private static final class ManualCatchUpModel implements Subscribable, ReplayAwareSubscriptions {
        private volatile CatchupListener listener;
        private volatile Consumer<CloudEvent> action;

        @Override
        public Subscription subscribe(String subscriptionId, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            this.action = action;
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
            return true;
        }

        @Override
        public boolean listenForCatchup(String subscriptionId, CatchupListener listener) {
            this.listener = listener;
            return true;
        }

        // A whole history read, from its start to its end, on the calling thread
        void replayHistory(CloudEvent... events) {
            Object episode = new Object();
            CatchupListener catchup = listener;
            if (catchup != null) {
                catchup.catchupStarted(episode);
            }
            Stream.of(events).forEach(action);
            if (catchup != null) {
                catchup.historyRead(episode);
            }
        }
    }
}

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

package org.occurrent.subscription.blocking.durable.catchup;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

@DisplayName("StreamCatchupListenerToldOfAStartThatWentStraightToLive")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(10)
class StreamCatchupListenerToldOfAStartThatWentStraightToLiveTest {

    private static final String X = "x";
    private static final String Y = "y";
    private static final Duration WAIT = Duration.ofSeconds(2);

    private final RecordingListener listener = new RecordingListener();
    private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private RepositionableLiveModel live;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void listen_to_the_catch_ups_of_x() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        live = new RepositionableLiveModel(inMemory);
        model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100));
        model.listenForCatchup(X, listener);
    }

    @AfterEach
    void shut_down() {
        model.shutdown();
        inMemory.shutdown();
    }

    @Test
    void a_start_at_now_tells_the_listener_once_that_it_started_live() {
        // Given
        write();

        // When
        Subscription subscription = model.subscribe(X, StartAt.now(), event -> received.add(event.getId()));

        // Then
        assertThat(subscription.waitUntilStarted(WAIT)).as("control: whether x started").isTrue();
        assertAll(
                () -> assertThat(listener.startedLive).as("startedLive() calls").hasValue(1),
                () -> assertThat(listener.started).as("episodes the listener saw start").isEmpty()
        );
    }

    @Test
    void a_start_that_reads_the_history_never_tells_the_listener_that_it_started_live() {
        // Given
        String historic = write();

        // When
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> received.add(event.getId()));
        await().atMost(WAIT).untilAsserted(() -> assertThat(listener.historyRead).as("episodes whose history was read").hasSize(1));
        String live = write();
        await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("events x received").contains(historic, live));

        // Then
        assertAll(
                () -> assertThat(listener.started).as("episodes the listener saw start").containsExactlyElementsOf(listener.historyRead),
                () -> assertThat(listener.startedLive).as("startedLive() calls").hasValue(0)
        );
    }

    @Test
    void a_subscribe_made_paused_at_now_tells_the_listener_on_its_first_resume_that_it_started_live() {
        // Given
        model.subscribePaused(X, null, StartAt.now(), event -> received.add(event.getId()));
        int toldWhilePaused = listener.startedLive.get();

        // When
        model.resumeSubscription(X);

        // Then
        assertAll(
                () -> assertThat(toldWhilePaused).as("startedLive() calls while paused").isZero(),
                () -> assertThat(listener.startedLive).as("startedLive() calls after the first resume").hasValue(1),
                () -> assertThat(listener.started).as("episodes the listener saw start").isEmpty()
        );
    }

    @Test
    void a_subscribe_made_paused_at_now_tells_the_listener_that_it_started_live_when_start_resumes_it() {
        // Given
        model.subscribePaused(X, null, StartAt.now(), event -> received.add(event.getId()));

        // When
        model.start(true);

        // Then
        assertThat(listener.startedLive).as("startedLive() calls").hasValue(1);
    }

    @Test
    void a_resume_after_a_later_pause_does_not_tell_the_listener_again() {
        // Given
        model.subscribePaused(X, null, StartAt.now(), event -> received.add(event.getId()));
        model.resumeSubscription(X);
        listener.startedLive.set(0);

        // When
        model.pauseSubscription(X);
        model.resumeSubscription(X);

        // Then
        assertThat(listener.startedLive).as("startedLive() calls after the second resume").hasValue(0);
    }

    @Test
    void a_subscribe_made_paused_that_reads_the_history_never_tells_the_listener_that_it_started_live() {
        // Given
        String historic = write();
        model.subscribePaused(X, null, StartAtTime.beginningOfTime(), event -> received.add(event.getId()));

        // When
        model.resumeSubscription(X);
        await().atMost(WAIT).untilAsserted(() -> assertThat(listener.historyRead).as("episodes whose history was read").hasSize(1));
        String live = write();
        await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("events x received").contains(historic, live));

        // Then
        assertAll(
                () -> assertThat(listener.started).as("episodes the listener saw start").containsExactlyElementsOf(listener.historyRead),
                () -> assertThat(listener.startedLive).as("startedLive() calls").hasValue(0)
        );
    }

    @Test
    void a_subscribe_at_now_on_a_stopped_model_tells_the_listener_that_it_started_live_once_the_model_starts() {
        // Given
        model.stop();
        model.subscribe(X, StartAt.now(), event -> received.add(event.getId()));
        int toldWhileStopped = listener.startedLive.get();

        // When
        model.start(true);

        // Then
        assertAll(
                () -> assertThat(toldWhileStopped).as("startedLive() calls while stopped").isZero(),
                () -> assertThat(listener.startedLive).as("startedLive() calls once started").hasValue(1)
        );
    }

    @Test
    void a_listener_added_while_the_subscription_is_held_paused_is_told_that_it_started_live() {
        // Given
        model.subscribePaused(X, null, StartAt.now(), event -> received.add(event.getId()));
        RecordingListener addedWhilePaused = new RecordingListener();
        model.listenForCatchup(X, addedWhilePaused);

        // When
        model.resumeSubscription(X);

        // Then
        assertThat(addedWhilePaused.startedLive).as("startedLive() calls").hasValue(1);
    }

    @Test
    void a_pause_on_another_thread_returns_while_the_first_resume_tells_the_listener() {
        // Given
        AtomicReference<Throwable> pauseFailed = new AtomicReference<>(new AssertionError("the listener was never told"));
        listener.whenStartedLive = () -> {
            CompletableFuture<Void> pause = CompletableFuture.runAsync(() -> model.pauseSubscription(X));
            pauseFailed.set(catchThrowable(() -> pause.get(WAIT.toMillis(), TimeUnit.MILLISECONDS)));
        };
        model.subscribePaused(X, null, StartAt.now(), event -> received.add(event.getId()));

        // When
        model.resumeSubscription(X);

        // Then
        assertThat(pauseFailed.get()).as("what the pause threw").isNull();
    }

    @Test
    void a_subscribe_made_paused_at_now_tells_the_listener_that_it_started_live_when_it_is_first_resumed_at_a_position() {
        // Given
        model.subscribePaused(X, null, StartAt.now(), event -> received.add(event.getId()));

        // When
        model.resumeSubscription(X, StartAt.now());

        // Then
        assertThat(listener.startedLive).as("startedLive() calls").hasValue(1);
    }

    @Test
    void a_subscribe_whose_listener_throws_when_told_that_it_started_live_still_delivers_events() {
        // Given
        listener.whenStartedLive = () -> {
            throw new IllegalStateException("the listener failed");
        };

        // When
        Throwable thrown = catchThrowable(() -> model.subscribe(X, StartAt.now(), event -> received.add(event.getId())));
        String live = write();

        // Then
        assertAll(
                () -> assertThat(thrown).as("what the subscribe threw").isNull(),
                () -> await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("events x received").containsExactly(live))
        );
    }

    @Test
    void a_resume_at_now_in_place_of_a_history_read_a_pause_held_ends_that_read_before_the_first_live_delivery() throws InterruptedException {
        // Given
        write();
        write();
        List<Integer> endedReadsAtADelivery = new CopyOnWriteArrayList<>();
        HeldAction action = new HeldAction(endedReadsAtADelivery);
        model.subscribe(X, StartAtTime.beginningOfTime(), action);
        action.pauseInTheFirstEvent();
        List<Integer> readsEndedBeforeTheResume = List.of(listener.historyRead.size());
        endedReadsAtADelivery.clear();

        // When
        live.afterSubscribe = id -> deliverALiveEventBeforeTheModelGoesOn();
        model.resumeSubscription(X, StartAt.now());

        // Then
        assertAll(
                () -> assertThat(readsEndedBeforeTheResume).as("control: history reads ended before the resume").containsExactly(0),
                () -> assertThat(endedReadsAtADelivery).as("history reads ended when the live event was delivered").containsExactly(1),
                () -> assertThat(listener.historyRead).as("episodes whose history read ended").containsExactlyElementsOf(listener.started),
                () -> assertThat(listener.startedLive).as("startedLive() calls").hasValue(1)
        );
    }

    @Test
    void a_resume_at_now_in_place_of_a_history_read_a_resume_started_ends_that_read_before_the_first_live_delivery() throws InterruptedException {
        // Given
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        useAStoreWithPositionsAnd(storage);
        write();
        write();
        List<Integer> endedReadsAtADelivery = new CopyOnWriteArrayList<>();
        HeldAction action = new HeldAction(endedReadsAtADelivery);
        model.subscribePaused(X, null, StartAt.subscriptionModelDefault(), action);
        storage.save(X, GlobalCheckpoint.of(0));
        model.resumeSubscription(X);
        action.pauseInTheFirstEvent();
        List<Integer> readsEndedBeforeTheResume = List.of(listener.historyRead.size());
        endedReadsAtADelivery.clear();

        // When
        live.afterResumeAtAPosition = this::deliverALiveEventBeforeTheModelGoesOn;
        model.resumeSubscription(X, StartAt.now());

        // Then
        assertAll(
                () -> assertThat(readsEndedBeforeTheResume).as("control: history reads ended before the resume").containsExactly(0),
                () -> assertThat(endedReadsAtADelivery).as("history reads ended when the live event was delivered").containsExactly(1),
                () -> assertThat(listener.historyRead).as("episodes whose history read ended").containsExactlyElementsOf(listener.started),
                () -> assertThat(listener.startedLive).as("startedLive() calls").hasValue(1)
        );
    }

    @Test
    void a_resume_at_now_that_throws_leaves_the_history_read_it_was_to_replace_open() throws InterruptedException {
        // Given
        write();
        write();
        HeldAction action = new HeldAction(new CopyOnWriteArrayList<>());
        model.subscribe(X, StartAtTime.beginningOfTime(), action);
        action.pauseInTheFirstEvent();
        live.beforeSubscribe = id -> {
            throw new IllegalStateException("the live delegate refused");
        };

        // When
        Throwable thrown = catchThrowable(() -> model.resumeSubscription(X, StartAt.now()));

        // Then
        assertAll(
                () -> assertThat(thrown).as("what the resume threw").hasMessage("the live delegate refused"),
                () -> assertThat(listener.historyRead).as("episodes whose history read ended").isEmpty(),
                () -> assertThat(listener.startedLive).as("startedLive() calls").hasValue(0)
        );
    }

    @Test
    void a_subscribe_at_now_after_a_cancel_in_the_middle_of_a_history_read_ends_that_read() throws InterruptedException {
        // Given
        write();
        write();
        HeldAction action = new HeldAction(new CopyOnWriteArrayList<>());
        model.subscribe(X, StartAtTime.beginningOfTime(), action);
        action.pauseInTheFirstEvent();
        model.cancelSubscription(X);

        // When
        model.subscribe(X, StartAt.now(), event -> received.add(event.getId()));

        // Then
        assertAll(
                () -> assertThat(listener.started).as("episodes the listener saw start").hasSize(1),
                () -> assertThat(listener.historyRead).as("episodes whose history read ended").containsExactlyElementsOf(listener.started),
                () -> assertThat(listener.startedLive).as("startedLive() calls").hasValue(1)
        );
    }

    @Test
    void a_subscribe_at_now_from_the_replay_action_of_another_subscription_tells_its_listener_that_it_started_live() {
        // Given
        write();
        RecordingListener listenerOfY = new RecordingListener();
        model.listenForCatchup(Y, listenerOfY);

        // When
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> model.subscribe(Y, StartAt.now(), ignored -> {
        }));

        // Then
        await().atMost(WAIT).untilAsserted(() -> assertThat(listener.historyRead).as("control: episodes of x whose history was read").hasSize(1));
        assertAll(
                () -> assertThat(listenerOfY.startedLive).as("startedLive() calls for y").hasValue(1),
                () -> assertThat(listener.startedLive).as("startedLive() calls for x").hasValue(0)
        );
    }

    @Test
    void a_subscribe_at_now_from_the_listener_of_another_subscriptions_history_read_tells_its_listener_that_it_started_live() {
        // Given
        write();
        RecordingListener listenerOfY = new RecordingListener();
        model.listenForCatchup(Y, listenerOfY);
        listener.whenHistoryRead = () -> model.subscribe(Y, StartAt.now(), ignored -> {
        });

        // When
        model.subscribe(X, StartAtTime.beginningOfTime(), event -> received.add(event.getId()));

        // Then
        await().atMost(WAIT).untilAsserted(() -> assertThat(listenerOfY.startedLive).as("startedLive() calls for y").hasValue(1));
    }

    @Test
    void a_start_whose_subscription_was_cancelled_and_made_again_before_the_listener_was_told_is_not_told() {
        // Given
        write();
        AtomicReference<Integer> toldBeforeTheNewSubscribe = new AtomicReference<>();
        StartAt startAt = StartAt.dynamic(() -> {
            if (toldBeforeTheNewSubscribe.get() == null) {
                // The calls to listeners wait while this thread is asked for the start of y
                model.subscribe(X, StartAt.now(), event -> received.add(event.getId()));
                toldBeforeTheNewSubscribe.set(listener.startedLive.get());
                model.cancelSubscription(X);
                model.subscribe(X, StartAtTime.beginningOfTime(), event -> received.add(event.getId()));
            }
            return StartAt.now();
        });

        // When
        model.subscribe(Y, startAt, ignored -> {
        });

        // Then
        await().atMost(WAIT).untilAsserted(() -> assertThat(listener.historyRead).as("episodes whose history was read").hasSize(1));
        assertAll(
                () -> assertThat(toldBeforeTheNewSubscribe).as("control: startedLive() calls before the cancel").hasValue(0),
                () -> assertThat(listener.startedLive).as("startedLive() calls").hasValue(0)
        );
    }

    private void useAStoreWithPositionsAnd(InMemoryCheckpointStorage storage) {
        model.shutdown();
        inMemory.shutdown();
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory);
        live = new RepositionableLiveModel(inMemory);
        model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
        model.listenForCatchup(X, listener);
    }

    // Called inside the live delegate's subscribe or resume, so the delivery comes before that call returns
    private void deliverALiveEventBeforeTheModelGoesOn() {
        String id = write();
        await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("events x received").contains(id));
    }

    // Keeps the replay in its first event until x is paused, and notes how many history reads had ended at each delivery
    private final class HeldAction implements Consumer<CloudEvent> {
        private final List<Integer> endedReadsAtADelivery;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch mayReturn = new CountDownLatch(1);

        private HeldAction(List<Integer> endedReadsAtADelivery) {
            this.endedReadsAtADelivery = endedReadsAtADelivery;
        }

        @Override
        public void accept(CloudEvent event) {
            endedReadsAtADelivery.add(listener.historyRead.size());
            entered.countDown();
            try {
                if (!mayReturn.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("control failed: the action was never released");
                }
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            received.add(event.getId());
        }

        // The pause returns once it has held the replay, after it has waited a second for this action
        private void pauseInTheFirstEvent() throws InterruptedException {
            assertThat(entered.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("control: whether the replay reached its first event").isTrue();
            model.pauseSubscription(X);
            mayReturn.countDown();
        }
    }

    private String write() {
        String id = UUID.randomUUID().toString();
        eventStore.write(UUID.randomUUID().toString(), List.of(CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build()));
        return id;
    }

    private static final class RepositionableLiveModel extends HookedSubscriptionModel implements RepositionableSubscriptions {
        private volatile Runnable afterResumeAtAPosition = () -> {
        };

        private RepositionableLiveModel(InMemorySubscriptionModel inMemory) {
            super(inMemory);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            Subscription subscription = resumeSubscription(subscriptionId);
            afterResumeAtAPosition.run();
            return subscription;
        }
    }

    private static final class RecordingListener implements CatchupListener {
        private final CopyOnWriteArrayList<Object> started = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<Object> historyRead = new CopyOnWriteArrayList<>();
        private final AtomicInteger startedLive = new AtomicInteger();
        private volatile Runnable whenStartedLive = () -> {
        };
        private volatile Runnable whenHistoryRead = () -> {
        };

        @Override
        public void catchupStarted(Object episode) {
            started.add(episode);
        }

        @Override
        public void historyRead(Object episode) {
            historyRead.add(episode);
            whenHistoryRead.run();
        }

        @Override
        public void startedLive() {
            startedLive.incrementAndGet();
            whenStartedLive.run();
        }
    }
}

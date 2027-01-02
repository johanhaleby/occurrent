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

import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayName("CatchupSubscriptionModelListenerToldOfAStartThatWentStraightToLive")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(10)
class CatchupSubscriptionModelListenerToldOfAStartThatWentStraightToLiveTest {

    private static final String X = "x";
    private static final Duration WAIT = Duration.ofSeconds(2);

    private final RecordingListener listener = new RecordingListener();
    private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void listen_to_the_catch_ups_of_x() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new CatchupSubscriptionModel(new RepositionableLiveModel(inMemory), eventStore, new CatchupSubscriptionModelConfig(100));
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
    void a_resume_at_now_in_the_middle_of_a_history_read_ends_that_read_and_tells_the_listener_that_it_started_live() throws InterruptedException {
        // Given
        holdXInTheMiddleOfItsHistory(AgnosticSubscriptionFilter.filter(Filter.all()));

        // When
        model.resumeSubscription(X, StartAt.now());

        // Then
        assertTheHistoryReadEndedAndXStartedLive();
    }

    @Test
    void a_subscribe_at_now_through_another_catch_up_model_ends_the_history_read_a_cancel_cut_short() throws InterruptedException {
        // Given
        holdXInTheMiddleOfItsHistory(AgnosticSubscriptionFilter.filter(Filter.all()));
        model.cancelSubscription(X);

        // When
        model.subscribe(X, StreamSubscriptionFilter.filter(Filter.all()), StartAt.now(), event -> received.add(event.getId()));

        // Then
        assertTheHistoryReadEndedAndXStartedLive();
    }

    private void assertTheHistoryReadEndedAndXStartedLive() {
        assertAll(
                () -> assertThat(listener.started).as("episodes the listener saw start").hasSize(1),
                () -> assertThat(listener.historyRead).as("episodes whose history read ended").containsExactlyElementsOf(listener.started),
                () -> assertThat(listener.startedLive).as("startedLive() calls").hasValue(1)
        );
    }

    // The pause returns once it has held the replay, after it has waited a second for the action
    private void holdXInTheMiddleOfItsHistory(SubscriptionFilter filter) throws InterruptedException {
        write();
        write();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch mayReturn = new CountDownLatch(1);
        model.subscribe(X, filter, StartAtTime.beginningOfTime(), event -> {
            entered.countDown();
            try {
                if (!mayReturn.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("control failed: the action was never released");
                }
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        assertThat(entered.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("control: whether the replay reached its first event").isTrue();
        model.pauseSubscription(X);
        mayReturn.countDown();
    }

    private String write() {
        String id = UUID.randomUUID().toString();
        eventStore.write(UUID.randomUUID().toString(), List.of(CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build()));
        return id;
    }

    private static final class RepositionableLiveModel extends HookedSubscriptionModel implements RepositionableSubscriptions {
        private RepositionableLiveModel(InMemorySubscriptionModel inMemory) {
            super(inMemory);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
        }
    }

    private static final class RecordingListener implements CatchupListener {
        private final CopyOnWriteArrayList<Object> started = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<Object> historyRead = new CopyOnWriteArrayList<>();
        private final AtomicInteger startedLive = new AtomicInteger();
        private volatile Runnable whenStartedLive = () -> {
        };

        @Override
        public void catchupStarted(Object episode) {
            started.add(episode);
        }

        @Override
        public void historyRead(Object episode) {
            historyRead.add(episode);
        }

        @Override
        public void startedLive() {
            startedLive.incrementAndGet();
            whenStartedLive.run();
        }
    }
}

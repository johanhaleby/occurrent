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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A subscription registered paused under a new id, while a {@code start(true)} has read the registrations and not yet
 * run the parked replays again, stays paused and gets no history until it is resumed.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupSubscriptionModelSubscribePausedOfANewIdDuringStartKeepsItPausedTest {

    private static final String Y = "y";
    private static final String Z = "z";
    private static final long BOUND_SECONDS = 15;

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final HookedSubscriptionModel liveDelegate = new HookedSubscriptionModel(inMemory);
    private final CatchupSubscriptionModel model = new CatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));

    @AfterEach
    void shut_down_without_waiting_for_a_call_that_never_returned() throws Exception {
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_subscription_registered_paused_under_a_new_id_during_a_start_gets_the_history_only_once_resumed() throws Exception {
        // Given y is registered paused after start(true) read the registrations and before it runs the parked replays again
        List<String> history = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            history.add(write(i));
        }
        List<String> idsDeliveredToY = new CopyOnWriteArrayList<>();
        model.stop();
        AtomicBoolean registered = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> registeringThrew = new AtomicReference<>();
        // The start of the live delegate comes after the start read the registrations and before it runs any replay again
        liveDelegate.beforeStart = () -> {
            if (registered.compareAndSet(false, true)) {
                try {
                    CompletableFuture.runAsync(() -> model.subscribePaused(Y, null, StartAtTime.beginningOfTime(), event -> idsDeliveredToY.add(event.getId())),
                            daemonExecutor("registration-of-y-during-the-start")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    registeringThrew.set(e);
                }
            }
        };

        // When
        CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);
        // Gives a replay of y 500 ms to deliver
        await().pollDelay(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> true);

        // Then
        assertThat(registered).as("whether y was registered during the start").isTrue();
        assertThat(registeringThrew.get()).as("what registering y during the start threw").isNull();
        assertAll(
                () -> assertThat(idsDeliveredToY).as("what y was delivered before it was resumed").isEmpty(),
                () -> assertThat(model.isPaused(Y)).as("whether y is paused once the start returned").isTrue());
        model.resumeSubscription(Y);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(idsDeliveredToY).as("what y was delivered once resumed").containsExactlyElementsOf(history));
    }

    @Test
    void a_subscription_registered_paused_under_a_new_id_while_the_start_reads_before_its_turn_gets_the_history_only_once_resumed() throws Exception {
        // Given y is registered paused after start(true) copied the registrations and before its turn begins the start on each child
        List<String> history = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            history.add(write(i));
        }
        List<String> idsDeliveredToY = new CopyOnWriteArrayList<>();
        // A subscription the read before the turn asks the live delegate about, so the hook below runs
        model.subscribe(Z, null, StartAt.now(), event -> {
        });
        model.stop();
        AtomicBoolean registered = new AtomicBoolean();
        AtomicReference<@Nullable String> registeredOnThread = new AtomicReference<>();
        AtomicReference<@Nullable Throwable> registeringThrew = new AtomicReference<>();
        liveDelegate.beforeIsPaused = id -> {
            if (readsBeforeTheTurn() && registered.compareAndSet(false, true)) {
                registeredOnThread.set(Thread.currentThread().getName());
                try {
                    CompletableFuture.runAsync(() -> model.subscribePaused(Y, null, StartAtTime.beginningOfTime(), event -> idsDeliveredToY.add(event.getId())),
                            daemonExecutor("registration-of-y-during-the-start")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    registeringThrew.set(e);
                }
            }
        };

        // When
        CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);
        // Gives a replay of y 500 ms to deliver
        await().pollDelay(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> true);

        // Then
        assertThat(registered).as("whether y was registered while the start read before its turn").isTrue();
        assertThat(registeredOnThread.get()).as("the thread that read before the turn as y was registered").isEqualTo("start-of-the-model");
        assertThat(registeringThrew.get()).as("what registering y during the start threw").isNull();
        assertAll(
                () -> assertThat(idsDeliveredToY).as("what y was delivered before it was resumed").isEmpty(),
                () -> assertThat(model.isPaused(Y)).as("whether y is paused once the start returned").isTrue());
        model.resumeSubscription(Y);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(idsDeliveredToY).as("what y was delivered once resumed").containsExactlyElementsOf(history));
    }

    @Test
    void a_subscription_paused_before_a_stop_while_the_start_reads_before_its_turn_is_resumed_by_that_start() throws Exception {
        // Given a is paused and then the model is stopped after start(true) copied the registrations and before its turn begins the start on each child
        String a = "a";
        String b = "b";
        List<String> idsDeliveredToA = new CopyOnWriteArrayList<>();
        model.subscribe(a, null, StartAt.now(), event -> idsDeliveredToA.add(event.getId()));
        model.subscribe(b, null, StartAt.now(), event -> {
        });
        model.pauseSubscription(b);
        AtomicBoolean pausedAndStopped = new AtomicBoolean();
        AtomicReference<@Nullable String> ranOnThread = new AtomicReference<>();
        AtomicReference<@Nullable Throwable> pausingAndStoppingThrew = new AtomicReference<>();
        liveDelegate.beforeIsPaused = id -> {
            if (readsBeforeTheTurn() && pausedAndStopped.compareAndSet(false, true)) {
                ranOnThread.set(Thread.currentThread().getName());
                try {
                    CompletableFuture.runAsync(() -> {
                        model.pauseSubscription(a);
                        model.stop();
                    }, daemonExecutor("pause-of-a-and-stop-during-the-start")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    pausingAndStoppingThrew.set(e);
                }
            }
        };

        // When
        CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);

        // Then
        assertThat(pausedAndStopped).as("whether a was paused and the model stopped while the start read before its turn").isTrue();
        assertThat(ranOnThread.get()).as("the thread that read before the turn as a was paused").isEqualTo("start-of-the-model");
        assertThat(pausingAndStoppingThrew.get()).as("what pausing a and stopping the model during the start threw").isNull();
        assertAll(
                () -> assertThat(model.isRunning()).as("whether the model is running once the start returned").isTrue(),
                () -> assertThat(model.isPaused(a)).as("whether a is paused once the start returned").isFalse(),
                () -> assertThat(model.isPaused(b)).as("whether b is paused once the start returned").isFalse());
        String writtenAfterTheStart = write(3);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(idsDeliveredToA).as("what a was delivered after the start").containsExactly(writtenAfterTheStart));
    }

    // The read before the turn lists the subscriptions the live delegate holds paused after it copied the registrations
    private static boolean readsBeforeTheTurn() {
        return StackWalker.getInstance().walk(frames -> frames.map(StackWalker.StackFrame::getMethodName).anyMatch("readBeforeTheTurn"::equals));
    }

    private String write(int minute) {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event")
                .withTime(OffsetDateTime.of(2026, 1, 1, 12, minute, 0, 0, ZoneOffset.UTC)).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event.getId();
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}

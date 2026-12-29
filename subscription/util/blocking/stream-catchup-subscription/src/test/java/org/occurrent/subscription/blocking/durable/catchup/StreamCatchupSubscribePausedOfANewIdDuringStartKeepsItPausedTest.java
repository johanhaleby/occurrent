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

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.StartAt;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * A subscription registered paused under a new id, while a {@code start(true)} has read the registrations and not yet
 * run the parked replays again, stays paused and gets no history until it is resumed.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupSubscribePausedOfANewIdDuringStartKeepsItPausedTest {

    private static final String Y = "y";
    private static final String Z = "z";

    private final OwedResumeStreamFixture fixture = new OwedResumeStreamFixture();

    @AfterEach
    void shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_subscription_registered_paused_under_a_new_id_during_a_start_gets_the_history_only_once_resumed() throws Exception {
        // Given y is registered paused after start(true) read the registrations and before it runs the parked replays again
        List<String> history = List.copyOf(fixture.idsWritten);
        List<String> idsDeliveredToY = new CopyOnWriteArrayList<>();
        fixture.model.stop();
        AtomicBoolean registered = new AtomicBoolean();
        AtomicBoolean parkedDuringTheStart = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> registeringThrew = new AtomicReference<>();
        fixture.model.runBetweenTheLiveStartAndTheResumes(() -> {
            if (registered.compareAndSet(false, true)) {
                try {
                    CompletableFuture.runAsync(() -> {
                        fixture.model.subscribePaused(Y, null, StartAtTime.beginningOfTime(), event -> idsDeliveredToY.add(event.getId()));
                        parkedDuringTheStart.set(fixture.model.hasParkedReplay(Y));
                    }, daemonExecutor("registration-of-y-during-the-start")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    registeringThrew.set(e);
                }
            }
        });

        // When
        CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);
        // Gives a replay of y 500 ms to deliver
        await().pollDelay(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> true);

        // Then
        assertThat(registered).as("whether y was registered during the start").isTrue();
        assertThat(registeringThrew.get()).as("what registering y during the start threw").isNull();
        assertThat(parkedDuringTheStart).as("whether the replay of y was parked before the start ran the parked replays again").isTrue();
        assertAll(
                () -> assertThat(idsDeliveredToY).as("what y was delivered before it was resumed").isEmpty(),
                () -> assertThat(fixture.model.isPaused(Y)).as("whether y is paused once the start returned").isTrue());
        fixture.model.resumeSubscription(Y);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(idsDeliveredToY).as("what y was delivered once resumed").containsExactlyElementsOf(history));
    }

    @Test
    void a_subscription_registered_paused_under_a_new_id_while_the_start_reads_before_its_turn_gets_the_history_only_once_resumed() throws Exception {
        // Given y is registered paused after start(true) copied the registrations and before its turn begins the start
        List<String> history = List.copyOf(fixture.idsWritten);
        List<String> idsDeliveredToY = new CopyOnWriteArrayList<>();
        // A subscription the read before the turn asks the live delegate about, so the hook below runs
        fixture.model.subscribe(Z, null, StartAt.now(), event -> {
        });
        fixture.model.stop();
        AtomicBoolean registered = new AtomicBoolean();
        AtomicReference<@Nullable String> registeredOnThread = new AtomicReference<>();
        AtomicReference<@Nullable Throwable> registeringThrew = new AtomicReference<>();
        fixture.wrapped.beforeIsPaused = id -> {
            if (readsBeforeTheTurn() && registered.compareAndSet(false, true)) {
                registeredOnThread.set(Thread.currentThread().getName());
                try {
                    CompletableFuture.runAsync(() -> fixture.model.subscribePaused(Y, null, StartAtTime.beginningOfTime(), event -> idsDeliveredToY.add(event.getId())),
                            daemonExecutor("registration-of-y-during-the-start")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    registeringThrew.set(e);
                }
            }
        };

        // When
        CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);
        // Gives a replay of y 500 ms to deliver
        await().pollDelay(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> true);

        // Then
        assertThat(registered).as("whether y was registered while the start read before its turn").isTrue();
        assertThat(registeredOnThread.get()).as("the thread that read before the turn as y was registered").isEqualTo("start-of-the-model");
        assertThat(registeringThrew.get()).as("what registering y during the start threw").isNull();
        assertAll(
                () -> assertThat(idsDeliveredToY).as("what y was delivered before it was resumed").isEmpty(),
                () -> assertThat(fixture.model.isPaused(Y)).as("whether y is paused once the start returned").isTrue());
        fixture.model.resumeSubscription(Y);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(idsDeliveredToY).as("what y was delivered once resumed").containsExactlyElementsOf(history));
    }

    // The read before the turn lists the subscriptions the live delegate holds paused after it copied the registrations
    private static boolean readsBeforeTheTurn() {
        return StackWalker.getInstance().walk(frames -> frames.map(StackWalker.StackFrame::getMethodName).anyMatch("readBeforeTheTurn"::equals));
    }
}

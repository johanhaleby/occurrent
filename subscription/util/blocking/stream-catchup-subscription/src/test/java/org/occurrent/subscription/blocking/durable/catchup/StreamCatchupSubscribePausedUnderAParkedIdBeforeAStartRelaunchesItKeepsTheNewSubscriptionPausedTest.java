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
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * A subscription registered paused under the id x, after x was cancelled, while a {@code start(true)} has read the
 * parked replay of the cancelled x and not yet run the parked replays again, stays paused and gets no history until it
 * is resumed.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupSubscribePausedUnderAParkedIdBeforeAStartRelaunchesItKeepsTheNewSubscriptionPausedTest {

    private final OwedResumeStreamFixture fixture = new OwedResumeStreamFixture();

    @AfterEach
    void shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_subscription_registered_paused_under_a_parked_id_before_the_start_ran_it_again_gets_the_history_only_once_resumed() throws Exception {
        // Given the replay of x is parked, and x is cancelled and registered paused anew before start(true) runs it again
        List<String> history = List.copyOf(fixture.idsWritten);
        List<String> idsDeliveredToTheNewSubscription = new CopyOnWriteArrayList<>();
        fixture.model.stop();
        fixture.model.subscribe(X, null, StartAtTime.beginningOfTime(), event -> fixture.idsDeliveredToX.add(event.getId()));
        assertThat(fixture.model.hasParkedReplay(X)).as("whether the replay of x is parked before the start").isTrue();
        AtomicBoolean replaced = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> replacingThrew = new AtomicReference<>();
        fixture.model.runBetweenTheLiveStartAndTheResumes(() -> {
            if (replaced.compareAndSet(false, true)) {
                try {
                    CompletableFuture.runAsync(() -> {
                        fixture.model.cancelSubscription(X);
                        fixture.model.subscribePaused(X, null, StartAtTime.beginningOfTime(), event -> idsDeliveredToTheNewSubscription.add(event.getId()));
                    }, daemonExecutor("replacement-of-x-during-the-start")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    replacingThrew.set(e);
                }
            }
        });

        // When
        CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);
        // Gives a replay of the new x 500 ms to deliver
        await().pollDelay(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> true);

        // Then
        assertThat(replaced).as("whether x was replaced during the start").isTrue();
        assertThat(replacingThrew.get()).as("what replacing x during the start threw").isNull();
        assertAll(
                () -> assertThat(idsDeliveredToTheNewSubscription).as("what the new x was delivered before it was resumed").isEmpty(),
                () -> assertThat(fixture.model.isPaused(X)).as("whether the new x is paused once the start returned").isTrue());
        fixture.model.resumeSubscription(X);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(idsDeliveredToTheNewSubscription).as("what the new x was delivered once resumed").containsExactlyElementsOf(history));
    }
}

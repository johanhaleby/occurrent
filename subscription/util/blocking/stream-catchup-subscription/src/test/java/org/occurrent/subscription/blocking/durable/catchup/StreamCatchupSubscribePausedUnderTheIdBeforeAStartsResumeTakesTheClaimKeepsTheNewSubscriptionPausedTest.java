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
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.BOUND_SECONDS;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.X;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;

/**
 * A subscription registered paused under the id x, after x was cancelled, while a {@code start(true)} that picked x to
 * resume asks the {@code StartAt} of the cancelled one and so before it took the claim of x, stays paused once the
 * start returns. The live delegate offers no prepared resume.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class StreamCatchupSubscribePausedUnderTheIdBeforeAStartsResumeTakesTheClaimKeepsTheNewSubscriptionPausedTest {

    private static final String START_THREAD = "start-of-the-model";

    private final OwedResumeStreamFixture fixture = new OwedResumeStreamFixture();

    @AfterEach
    void shut_down() throws Exception {
        fixture.releaseTheReadAndShutDown();
    }

    @Test
    void a_subscription_registered_paused_under_the_id_before_the_start_claimed_the_resume_stays_paused_and_gets_no_later_event() throws Exception {
        // Given x is paused through the model, and x is cancelled and registered paused anew when the start asks its StartAt
        List<String> idsDeliveredToTheNewSubscription = new CopyOnWriteArrayList<>();
        AtomicBoolean replaced = new AtomicBoolean();
        AtomicReference<Throwable> replacingThrew = new AtomicReference<>();
        fixture.givenAPausedX(StartAt.dynamic(() -> {
            if (Thread.currentThread().getName().equals(START_THREAD) && replaced.compareAndSet(false, true)) {
                try {
                    CompletableFuture.runAsync(() -> {
                        fixture.model.cancelSubscription(X);
                        fixture.model.subscribePaused(X, null, StartAt.now(), event -> idsDeliveredToTheNewSubscription.add(event.getId()));
                    }, daemonExecutor("replacement-of-x-during-the-start")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    replacingThrew.set(e);
                }
            }
            return StartAt.now();
        }));
        assertThat(fixture.inMemory.isPaused(X)).as("whether the live delegate holds x paused").isTrue();

        // When a start(true) resumes what the live delegate holds paused
        CompletableFuture.runAsync(() -> fixture.model.start(true), daemonExecutor(START_THREAD)).get(BOUND_SECONDS, TimeUnit.SECONDS);

        // Then
        assertThat(replaced).as("whether the start asked the StartAt of x, which replaces x").isTrue();
        assertThat(replacingThrew.get()).as("what replacing x during the start threw").isNull();
        assertThat(fixture.model.isPaused(X)).as("whether the new x is paused once the start returned").isTrue();
        assertThat(fixture.inMemory.isPaused(X)).as("whether the live delegate holds the new x paused once the start returned").isTrue();
        String writtenAfterTheStart = fixture.write();
        // Gives a delivery to the new x 500 ms to arrive
        await().pollDelay(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> true);
        assertThat(idsDeliveredToTheNewSubscription).as("what the new x was delivered after the start returned").doesNotContain(writtenAfterTheStart);
    }
}

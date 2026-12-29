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
 * A subscription registered paused under the id x, after x was cancelled, while a {@code start(true)} has read the
 * parked replay of the cancelled x and not yet run the parked replays again, stays paused and gets no history until it
 * is resumed.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(120)
class CatchupSubscriptionModelSubscribePausedUnderAParkedIdBeforeAStartRelaunchesItKeepsTheNewSubscriptionPausedTest {

    private static final String X = "x";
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
    void a_subscription_registered_paused_under_a_parked_id_before_the_start_ran_it_again_gets_the_history_only_once_resumed() throws Exception {
        // Given the replay of x is parked, and x is cancelled and registered paused anew before start(true) runs it again
        List<String> history = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            history.add(write(i));
        }
        List<String> idsDeliveredToTheCancelledSubscription = new CopyOnWriteArrayList<>();
        List<String> idsDeliveredToTheNewSubscription = new CopyOnWriteArrayList<>();
        model.stop();
        model.subscribe(X, null, StartAtTime.beginningOfTime(), event -> idsDeliveredToTheCancelledSubscription.add(event.getId()));
        AtomicBoolean replaced = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> replacingThrew = new AtomicReference<>();
        // The start of the live delegate comes after the start read the registrations and before it runs any replay again
        liveDelegate.beforeStart = () -> {
            if (replaced.compareAndSet(false, true)) {
                try {
                    CompletableFuture.runAsync(() -> {
                        model.cancelSubscription(X);
                        model.subscribePaused(X, null, StartAtTime.beginningOfTime(), event -> idsDeliveredToTheNewSubscription.add(event.getId()));
                    }, daemonExecutor("replacement-of-x-during-the-start")).get(BOUND_SECONDS, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    replacingThrew.set(e);
                }
            }
        };

        // When
        CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model")).get(BOUND_SECONDS, TimeUnit.SECONDS);
        // Gives a replay of the new x 500 ms to deliver
        await().pollDelay(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> true);

        // Then
        assertThat(replaced).as("whether x was replaced during the start").isTrue();
        assertThat(replacingThrew.get()).as("what replacing x during the start threw").isNull();
        assertThat(idsDeliveredToTheCancelledSubscription).as("what the cancelled x was delivered, whose replay was parked").isEmpty();
        assertAll(
                () -> assertThat(idsDeliveredToTheNewSubscription).as("what the new x was delivered before it was resumed").isEmpty(),
                () -> assertThat(model.isPaused(X)).as("whether the new x is paused once the start returned").isTrue());
        model.resumeSubscription(X);
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(idsDeliveredToTheNewSubscription).as("what the new x was delivered once resumed").containsExactlyElementsOf(history));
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

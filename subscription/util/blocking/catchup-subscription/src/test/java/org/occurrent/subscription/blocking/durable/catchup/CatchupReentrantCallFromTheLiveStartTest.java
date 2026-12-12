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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@code start(true)} made from inside the live delegate's start(false), which runs under the model lock, leaves
 * its resumes until the model lock is free, so it returns before any of them runs and each subscription is then opened
 * in the live delegate once. A pause made after it, still inside the live start, takes the resume of that subscription off.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class CatchupReentrantCallFromTheLiveStartTest {

    private static final String X = "x";
    private static final String Y = "y";
    private static final long BOUND_SECONDS = 20;
    private static final Duration LONG_ENOUGH_FOR_A_RESUME_TO_ACT = Duration.ofSeconds(1);

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final HookedSubscriptionModel live = new HookedSubscriptionModel(inMemory);
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
    private final Map<String, List<String>> delivered = new ConcurrentHashMap<>();
    private final Map<String, List<String>> subscribedInTheLiveDelegate = new ConcurrentHashMap<>();
    private final AtomicBoolean armed = new AtomicBoolean();
    private final CountDownLatch nestedStartReturned = new CountDownLatch(1);
    private final AtomicReference<@Nullable Throwable> nestedStartThrew = new AtomicReference<>();
    private SubscriptionModel model;

    @AfterEach
    void release_and_shut_down() throws Exception {
        CompletableFuture.runAsync(() -> {
            if (model != null) {
                model.shutdown();
            }
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stream", "dispatcher"})
    void a_start_true_made_from_inside_the_live_start_returns_before_its_resumes_run_and_each_is_resumed_once_the_outer_start_released_the_lock(String kind) throws Exception {
        // Given x and y handed over and paused, and the model stopped
        createTheModel(kind);
        givenHandedOverAndPaused(X);
        givenHandedOverAndPaused(Y);
        model.stop();
        int opensOfXBefore = opensOf(X);
        int opensOfYBefore = opensOf(Y);
        List<String> resumedInTheLiveStart = new CopyOnWriteArrayList<>();
        live.beforeStart = () -> {
            if (armed.compareAndSet(true, false)) {
                aNestedStartTrue();
                resumedInTheLiveStart.addAll(live.resumed);
            }
        };
        armed.set(true);

        // When the model is started with start(false), whose live start makes a start(true)
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(false), daemonExecutor("start-of-the-model"));

        // Then the nested start returned before any subscription was resumed, and each is resumed once the outer start returned
        assertThatTheNestedStartReturned();
        assertThat(start).as("the outer start").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(resumedInTheLiveStart).as("the subscriptions the live delegate resumed before the nested start returned").isEmpty();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(live.isRunning(X)).as("whether x runs in the live delegate").isTrue();
            assertThat(live.isRunning(Y)).as("whether y runs in the live delegate").isTrue();
        });
        String written = write();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(deliveredTo(X)).as("the events x got").contains(written);
            assertThat(deliveredTo(Y)).as("the events y got").contains(written);
        });
        assertThat(opensOf(X) - opensOfXBefore).as("the opens of x in the live delegate since the start").isOne();
        assertThat(opensOf(Y) - opensOfYBefore).as("the opens of y in the live delegate since the start").isOne();
        assertThat(deliveredTo(X)).as("the deliveries to x of the event written after the start").filteredOn(written::equals).hasSize(1);
        assertThat(deliveredTo(Y)).as("the deliveries to y of the event written after the start").filteredOn(written::equals).hasSize(1);
        assertThat(live.resumingStarts.get()).as("the starts of the live delegate that resume").isZero();
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stream", "dispatcher"})
    void a_pause_of_x_made_from_inside_the_live_start_after_a_start_true_made_there_takes_the_resume_of_x_off(String kind) throws Exception {
        // Given x and y handed over and paused, and the model stopped
        createTheModel(kind);
        givenHandedOverAndPaused(X);
        givenHandedOverAndPaused(Y);
        model.stop();
        int opensOfXBefore = opensOf(X);
        AtomicReference<@Nullable Throwable> pauseThrew = new AtomicReference<>();
        live.beforeStart = () -> {
            if (armed.compareAndSet(true, false)) {
                aNestedStartTrue();
                try {
                    model.pauseSubscription(X);
                } catch (Throwable e) {
                    pauseThrew.set(e);
                }
            }
        };
        armed.set(true);

        // When the model is started with start(false), whose live start makes a start(true) and then pauses x
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(false), daemonExecutor("start-of-the-model"));

        // Then the pause takes the resume of x off, so y is resumed and x stays paused and unopened
        assertThatTheNestedStartReturned();
        assertThat(start).as("the outer start").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(pauseThrew.get()).as("what the pause of x made after the nested start threw").isNull();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(Y)).as("whether y runs in the live delegate").isTrue());
        String written = write();
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(deliveredTo(Y)).as("the events y got").contains(written));
        await().during(LONG_ENOUGH_FOR_A_RESUME_TO_ACT).atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(model.isPaused(X)).as("whether x stays paused").isTrue();
            assertThat(opensOf(X)).as("the opens of x in the live delegate since the start").isEqualTo(opensOfXBefore);
            assertThat(deliveredTo(X)).as("the events x got").doesNotContain(written);
        });
    }

    private void createTheModel(String kind) {
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100);
        live.beforeSubscribe = id -> subscribedInTheLiveDelegate.computeIfAbsent(id, __ -> new CopyOnWriteArrayList<>()).add(id);
        model = kind.equals("stream") ? new StreamCatchupSubscriptionModel(live, eventStore, config) : new CatchupSubscriptionModel(live, eventStore, config);
    }

    private void givenHandedOverAndPaused(String id) {
        model.subscribe(id, StartAtTime.beginningOfTime(), event -> deliveredTo(id).add(event.getId()));
        await().atMost(BOUND_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> assertThat(live.isRunning(id)).as("whether " + id + " runs in the live delegate").isTrue());
        model.pauseSubscription(id);
        assertThat(model.isPaused(id)).as("whether " + id + " is paused before the start").isTrue();
    }

    private void aNestedStartTrue() {
        try {
            model.start(true);
        } catch (Throwable e) {
            nestedStartThrew.set(e);
        } finally {
            nestedStartReturned.countDown();
        }
    }

    private void assertThatTheNestedStartReturned() throws InterruptedException {
        assertThat(nestedStartReturned.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the nested start returned").isTrue();
        assertThat(nestedStartThrew.get()).as("what the nested start threw").isNull();
    }

    private int opensOf(String id) {
        return subscribedInTheLiveDelegate.getOrDefault(id, List.of()).size() + (int) live.resumed.stream().filter(id::equals).count();
    }

    private List<String> deliveredTo(String id) {
        return delivered.computeIfAbsent(id, __ -> new CopyOnWriteArrayList<>());
    }

    private String write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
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
